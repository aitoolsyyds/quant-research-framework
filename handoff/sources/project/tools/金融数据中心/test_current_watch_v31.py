"""Current eligibility tests with isolated T7 files, including a model-clock forgery."""
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch
import unittest

import current_watch_v31 as current
from research_v31 import MOM, GP, ROC, TASKS, guard, sha
from test_research_v3 import example, BOARDS, render, AT, VERSION
from center import ROOT, read


class Current(unittest.TestCase):
    def test_bound_delivery(self):
        tmp=ROOT/'.临时计算'
        guard(tmp)
        with TemporaryDirectory(dir=tmp) as folder,patch.object(current.writer,'BASE',Path(folder)), \
                patch.object(current,'PROOFS',Path(folder)):
            base=Path(folder)
            p=base/'输入'/'sample.json'
            p.parent.mkdir()
            proof=base/'proof.json'
            for line,factors in [('long',[MOM,GP]),('short',[ROC])]:
                args=dict(line=line,as_of=AT,source_version=VERSION)
                rows=[example(i) for i in range(26)]
                for row in rows:
                    for field in set([MOM,GP,ROC])-set(factors):
                        del row[field]
                ids=[r['security_id'] for r in rows]
                p.write_bytes(current.writer.encode(dict(args,rows=rows,expected_ids=ids,purpose='research_only')))
                records={r['security_id']:dict(ticker=r['ticker'],reason=None,risk=None,
                    signals={f:dict(grade='A',actual_at=AT) for f in factors}) for r in rows}
                e=dict(args,scope='current',universe_complete=True,records=records,
                       valid_until='2099-01-01T00:00:00+00:00',tasks=sha(TASKS),
                       input_sha256=sha(p),evidence_sha256={str(TASKS):sha(TASKS)})
                def emit():
                    proof.write_bytes(current.writer.encode(e))
                    return current.deliver(p,sha(p),proof,sha(proof),**args)
                for grade in ('B','C','D'):
                    records[ids[1]]['signals'][factors[0]]['grade']=grade
                    with self.assertRaises(ValueError):emit()
                records[ids[1]]['signals'][factors[0]]['grade']='A'
                for k,v in [('scope','history'),('universe_complete',False),('valid_until',AT),
                            ('records',dict(list(records.items())[:-1])),('evidence_sha256',{})]:
                    old=e[k]
                    e[k]=v
                    with self.assertRaises(ValueError):emit()
                    e[k]=old
                for name in BOARDS[line]:
                    packet=read(emit()/(name+'.json'))
                    self.assertIn('已评分 26',render(line,name,packet))


if __name__=='__main__':
    unittest.main()
