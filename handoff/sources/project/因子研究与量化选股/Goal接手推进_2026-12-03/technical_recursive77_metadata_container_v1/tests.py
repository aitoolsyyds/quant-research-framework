import unittest,tempfile,json,tarfile,gzip,io,copy
from pathlib import Path
import container as C
class Cases(unittest.TestCase):
 def test_exact_bytes_survive_without_original_physical_metadata(self):
  with tempfile.TemporaryDirectory()as t:
   root=Path(t);original=root/'original.json';raw=b'{ "x": [1, null], "escaped": "\\u4e2d" }\n';original.write_bytes(raw);plan={'documents':{'stored/group_000/COMMIT.json':{'original_json':C.pin(original)}}};ref=C.pack(plan,root/'metadata.tar.gz');original.unlink();m=C.Metadata(ref,plan);self.assertEqual(m.raw('stored/group_000/COMMIT.json'),raw);self.assertFalse(m.source('stored/group_000/COMMIT.json')['physical_original_file_required']);self.assertEqual(m.doc('stored/group_000/COMMIT.json')['x'],[1,None])
 def test_wrong_physical_and_original_member_hash_rejected(self):
  with tempfile.TemporaryDirectory()as t:
   r=Path(t);p=r/'a';p.write_bytes(b'{}');plan={'documents':{'a':{'original_json':C.pin(p)}}};ref=C.pack(plan,r/'a.tar.gz');bad=ref|{'sha256':'0'*64}
   with self.assertRaises(AssertionError):C.Metadata(bad,plan)
   wrong=copy.deepcopy(plan);wrong['documents']['a']['original_json']['sha256']='0'*64
   with self.assertRaises(AssertionError):C.Metadata(ref,wrong)
 def test_duplicate_traversal_and_symlink_members_rejected(self):
  with tempfile.TemporaryDirectory()as t:
   r=Path(t);p=r/'a';p.write_bytes(b'{}');plan={'documents':{'a':{'original_json':C.pin(p)}}}
   for kind in ['duplicate','traversal','symlink','missing']:
    dest=r/(kind+'.tar.gz')
    with tarfile.open(dest,'w:gz',format=tarfile.USTAR_FORMAT)as archive:
     names=['a','a']if kind=='duplicate'else['../a']if kind=='traversal'else['a']if kind=='symlink'else[]
     for name in names:
      info=tarfile.TarInfo(name);info.size=2
      if kind=='symlink':info.type=tarfile.SYMTYPE;info.linkname='/tmp/other';archive.addfile(info)
      else:archive.addfile(info,io.BytesIO(b'{}'))
    with self.assertRaises(AssertionError):C.Metadata(C.pin(dest),plan)
if __name__=='__main__':
 result=unittest.TextTestRunner(verbosity=2).run(unittest.defaultTestLoader.loadTestsFromTestCase(Cases));Path(__file__).with_name('TEST_RESULT.json').write_text(json.dumps(dict(tests=result.testsRun,failures=len(result.failures),errors=len(result.errors),fixture_only=True,actual_sources_deleted=False),indent=2));raise SystemExit(not result.wasSuccessful())
