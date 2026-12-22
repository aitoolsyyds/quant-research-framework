from unittest.mock import patch
import io, tempfile, subprocess, sys, urllib.error, zipfile, unittest
from center import guard, sha, M, ROOT, write, now
from acquire import retry, receive, download, validate
class Cases(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.p=ROOT/'.临时计算'/self.temp.name/'test.zip'
        self.i=dict(id='test',path=str(self.p),version='test',endpoint='fixture',fields=['a','b'])
        self.stream=io.BytesIO()
        with zipfile.ZipFile(self.stream,'w') as z:z.writestr('test.csv','a,b\n10,20\n')
        self.data=self.stream.getvalue()
        self.p.write_bytes(self.data)
        self.h=sha(self.p)
    def test_crc(self):
        self.p.write_bytes(self.data.replace(b'10,20',b'20,10'))
        with self.assertRaises(zipfile.BadZipFile):validate(self.p,['a','b'],sha(self.p))
    def test_schema(self):
        with self.assertRaisesRegex(ValueError,'schema'):validate(self.p,['a','c'],self.h)
    def test_reuse_and_corruption(self):
        write(self.p.with_suffix('.json'),dict(task='test',version='test',sha256=self.h))
        for _ in range(2):self.assertEqual(download('test',self.i)['sha256'],self.h)
        self.p.write_bytes(self.data.replace(b'10,20',b'20,10'))
        with self.assertRaisesRegex(ValueError,'hash'):download('test',self.i)
    def test_space(self):
        with self.assertRaisesRegex(ValueError,'space'):guard(self.p,10**18)
    def test_unmounted(self):
        with patch('quant_results_volume.subprocess.run',side_effect=OSError):
            with self.assertRaises(RuntimeError):guard(self.p)
    def test_retry(self):
        calls=[]
        def op():
            if not calls:raise urllib.error.HTTPError('',429,'',{'Retry-After':'7'},None)
            return 1
        self.assertEqual(retry(op,calls.append),1)
        self.assertEqual(calls,[7])
    def test_restart(self):
        tmp=self.p.with_suffix('.partial')
        r=subprocess.run([sys.executable,'-B','-c',"import sys,os;open(sys.argv[1],'wb').write(b'bad');os._exit(7)",str(tmp)])
        self.assertEqual(r.returncode,7)
        self.assertTrue(tmp.exists())
        stream=io.BytesIO(self.data)
        stream.headers={'Content-Length':str(len(self.data))}
        self.assertEqual(receive(stream,tmp)['sha256'],self.h)
    def test_interrupted(self):
        stream=io.BytesIO(b'part')
        stream.headers={'Content-Length':'99'}
        with self.assertRaises(ConnectionError):receive(stream,self.p.with_suffix('.partial'))
        self.assertEqual(sha(self.p),self.h)
if __name__=='__main__':
    guard()
    result=unittest.main(exit=False,verbosity=2).result
    write(M/'故障测试.json',dict(at=now(),passed=result.wasSuccessful(),count=result.testsRun,simulated=['disconnect','low_space','429','truncation'],code=sha(M.parent.parent/'金融数据中心/00_执行管理/八阶段实施计划.md')))
    sys.exit(not result.wasSuccessful())
