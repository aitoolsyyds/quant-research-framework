"""Exercise the external writer on artificial fixtures in a private T7 temporary directory."""
from tempfile import TemporaryDirectory
from pathlib import Path
from unittest.mock import patch
import unittest
import export_watch_v3 as writer
from research_v3 import ROOT, guard, sha, read
from test_research_v3 import AT, VERSION, BOARDS, example, render


class TestStorage(unittest.TestCase):
    def test_external_round_trip(self):
        temp=ROOT/'.临时计算'
        guard(temp)
        with TemporaryDirectory(dir=temp) as d, patch.object(writer,'BASE',Path(d)):
            pool=Path(d)/'输入'/'fixture.json'
            pool.parent.mkdir()
            for line in BOARDS:
                rows=[example(i) for i in range(27)]
                args=dict(line=line,as_of=AT,source_version=VERSION)
                data=dict(args,expected_ids=[r['security_id'] for r in rows],rows=rows,purpose='research_only')
                for r in rows:
                    for field in (['TALIB::ROC'] if line=='long' else ['JKP153:ret_12_1','JKP153:gp_at']):
                        del r[field]
                pool.write_bytes(writer.encode(data))
                digest=sha(pool)
                with patch.object(Path,'rename',side_effect=OSError('interrupted')):
                    with self.assertRaises(OSError):
                        writer.export(pool,digest,**args)
                self.assertFalse(list((Path(d)/'观察'/line).rglob('来源.json')))
                out=writer.export(pool,digest,**args)
                self.assertEqual(out,writer.export(pool,digest,**args))
                files=read(out/'来源.json')['files']
                self.assertEqual(files,{k:sha(out/k) for k in files})
                for name in BOARDS[line]:
                    self.assertIn('已评分 27',render(line,name,read(out/(name+'.json'))))
                damaged=out/next(iter(files))
                damaged.write_bytes(b'x'*damaged.stat().st_size)
                with self.assertRaises(ValueError):
                    writer.export(pool,digest,**args)
                pool.write_bytes(writer.encode(dict(data,rows=rows[:-1])))
                for key in [digest,sha(pool)]:
                    with self.assertRaises(ValueError):
                        writer.export(pool,key,**args)


if __name__=='__main__':
    unittest.main(verbosity=2)
