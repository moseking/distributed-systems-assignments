"""Record every test's specification and measured output, including failures."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import unittest

ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0,str(ROOT))


class RecordingResult(unittest.TextTestResult):
    def __init__(self,*args,**kwargs): super().__init__(*args,**kwargs); self.records=[]
    def record(self,test,status,error=None):
        spec=getattr(test,test._testMethodName).spec
        self.records.append({**spec,'actual':test.actual,'status':status,**({'error':error} if error else {})})
    def addSuccess(self,test): super().addSuccess(test); self.record(test,'PASS')
    def addFailure(self,test,err): super().addFailure(test,err); self.record(test,'FAIL',self._exc_info_to_string(err,test))
    def addError(self,test,err): super().addError(test,err); self.record(test,'FAIL',self._exc_info_to_string(err,test))


def main():
    p=argparse.ArgumentParser(); p.add_argument('--output',type=Path,default=ROOT/'logs')
    p.add_argument('--work-dir',type=Path); args=p.parse_args(); args.output.mkdir(parents=True,exist_ok=True)
    if args.work_dir: os.environ['LECT08_TEST_WORK']=str(args.work_dir.resolve())
    suite=unittest.defaultTestLoader.discover(str(ROOT/'tests'),pattern='test_*.py',top_level_dir=str(ROOT))
    result=unittest.TextTestRunner(verbosity=2,resultclass=RecordingResult).run(suite)
    summary={'utc':datetime.now(timezone.utc).isoformat(),'python':sys.version,'total':result.testsRun,
             'pass':sum(r['status']=='PASS' for r in result.records),'fail':len(result.failures)+len(result.errors),
             'tests':sorted(result.records,key=lambda r:r['id'])}
    (args.output/'test_results.json').write_text(json.dumps(summary,indent=2,ensure_ascii=False),encoding='utf8')
    lines=['# Executed test results','',f"TOTAL={summary['total']} PASS={summary['pass']} FAIL={summary['fail']}",'']
    for r in summary['tests']:
        lines += [f"## {r['id']} {r['objective']} ({r['level']})",f"- Input: {r['input']}",
                  f"- Expected: {r['expected']}",f"- Actual: `{json.dumps(r['actual'],ensure_ascii=False)}`",f"- Result: **{r['status']}**",'']
    (args.output/'TEST_RESULTS.md').write_text('\n'.join(lines),encoding='utf8')
    print(f"TOTAL={summary['total']} PASS={summary['pass']} FAIL={summary['fail']}")
    return 0 if result.wasSuccessful() else 1


if __name__=='__main__': raise SystemExit(main())
