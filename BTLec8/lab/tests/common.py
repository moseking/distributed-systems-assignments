"""Test metadata and scratch paths; no package installation or global changes."""
import os
from pathlib import Path
import unittest
import uuid
from models.kv_record import KVRecord


def case(test_id, objective, inputs, expected, level='unit'):
    def deco(fn):
        fn.spec={'id':test_id,'objective':objective,'input':inputs,'expected':expected,'level':level}
        return fn
    return deco


def work_path(label):
    base=Path(os.environ.get('LECT08_TEST_WORK',Path(__file__).resolve().parents[1]/'logs'/'test_runs'))
    base.mkdir(parents=True,exist_ok=True)
    return base/(label+'_'+uuid.uuid4().hex[:10])


def record(version=1,key='x',value='Bob',delete=False,uid=None):
    return KVRecord(key,None if delete else value,version,delete,100.0,uid or f'update-{key}-{version}')


class RecordedTest(unittest.TestCase):
    def setUp(self): self.actual={}
    def seen(self,**values): self.actual.update(values)
