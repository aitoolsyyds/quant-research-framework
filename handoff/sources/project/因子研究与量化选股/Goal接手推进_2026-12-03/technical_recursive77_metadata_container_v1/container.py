"""Explicit lossless metadata source, never a fake physical COMMIT pin."""
from pathlib import Path,PurePosixPath
import gzip,tarfile,hashlib,json,io
MAX_RAW=8<<20;MAX_ENCODED=4<<20;MAX_MEMBERS=309

def pin(p):
 p=Path(p);h=hashlib.sha256();n=0
 with p.open('rb')as f:
  for block in iter(lambda:f.read(1<<20),b''):n+=len(block);h.update(block)
 return dict(path=str(p.resolve()),bytes=n,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'EXACT_PHYSICAL_SOURCE_PIN';return Path(ref['path'])
def safe(name):
 p=PurePosixPath(name);assert name==str(p)and not p.is_absolute()and'..'not in p.parts and name!='.','EXACT_RELATIVE_MEMBER'
def pack(plan,dest):
 expected=plan['documents'];assert 0<len(expected)<=MAX_MEMBERS and sum(x['original_json']['bytes']for x in expected.values())<=MAX_RAW
 with Path(dest).open('xb')as raw:
  with gzip.GzipFile(fileobj=raw,mode='wb',mtime=0)as gz:
   with tarfile.open(fileobj=gz,mode='w|',format=tarfile.USTAR_FORMAT)as archive:
    for name,item in sorted(expected.items()):
     safe(name);data=checked(item['original_json']).read_bytes();info=tarfile.TarInfo(name);info.size=len(data);info.mtime=0;info.uid=info.gid=0;info.mode=0o400;archive.addfile(info,io.BytesIO(data))
 ref=pin(dest);assert ref['bytes']<=MAX_ENCODED;return ref
class Metadata:
 def __init__(self,physical,plan):
  checked(physical);assert physical['bytes']<=MAX_ENCODED;self.documents={};total=0;expected=plan['documents'];assert len(expected)<=MAX_MEMBERS
  with tarfile.open(physical['path'],mode='r|gz')as archive:
   for member in archive:
    safe(member.name);assert member.isfile()and member.name in expected and member.name not in self.documents,'EXACT_ONCE_REGULAR_EXPECTED_MEMBER';ref=expected[member.name]['original_json'];assert member.size==ref['bytes']and 0<=member.size<=MAX_RAW;total+=member.size;assert total<=MAX_RAW
    stream=archive.extractfile(member);data=stream.read(member.size+1);assert len(data)==member.size and hashlib.sha256(data).hexdigest()==ref['sha256'],'LOSSLESS_ORIGINAL_JSON_BYTES';self.documents[member.name]=data
  assert set(self.documents)==set(expected),'COMPLETE_EXACT_MEMBER_SET';self.physical=physical;self.plan=plan
 def raw(self,name):safe(name);assert name in self.documents;return self.documents[name]
 def doc(self,name):return json.loads(self.raw(name))
 def source(self,name):
  return dict(kind='PINNED_METADATA_CONTAINER_MEMBER_V1',container=self.physical,member=name,original_json=self.plan['documents'][name]['original_json'],physical_original_file_required=False)
