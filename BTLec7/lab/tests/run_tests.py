"""Run tests with machine-readable actual outcomes and a human-readable matrix."""
import argparse
import json
import sys
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
from tests.test_consistency import ConsistencyTests


class RecordingResult(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.records = []

    def record(self, test, status, error=None):
        spec = getattr(test, test._testMethodName).spec
        self.records.append({**spec, "actual": test.actual, "status": status,
                             **({"error": error} if error else {})})

    def addSuccess(self, test):
        super().addSuccess(test)
        self.record(test, "PASS")

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.record(test, "FAIL", self._exc_info_to_string(err, test))

    def addError(self, test, err):
        super().addError(test, err)
        self.record(test, "FAIL", self._exc_info_to_string(err, test))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, default=ROOT / "logs")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(ConsistencyTests)
    result = unittest.TextTestRunner(verbosity=2, resultclass=RecordingResult).run(suite)
    summary = {"utc": datetime.now(timezone.utc).isoformat(), "python": sys.version,
               "total": result.testsRun, "pass": sum(r["status"] == "PASS" for r in result.records),
               "fail": len(result.failures) + len(result.errors), "tests": result.records}
    (args.output / "test_results.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    lines = ["# Executed test matrix", "", f"Total {summary['total']} | PASS {summary['pass']} | FAIL {summary['fail']}", ""]
    for r in result.records:
        lines += [f"## {r['id']} {r['objective']}", f"- Input: {r['input']}",
                  f"- Expected: {r['expected']}", f"- Actual: `{json.dumps(r['actual'], ensure_ascii=False)}`",
                  f"- Result: **{r['status']}**", ""]
    (args.output / "TEST_RESULTS.md").write_text("\n".join(lines), encoding="utf-8")
    print(f"TOTAL={summary['total']} PASS={summary['pass']} FAIL={summary['fail']}")
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
