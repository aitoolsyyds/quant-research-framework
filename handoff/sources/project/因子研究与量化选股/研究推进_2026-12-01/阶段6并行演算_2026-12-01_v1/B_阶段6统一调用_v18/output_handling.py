"""One output root, single writer, pre-write byte accounting; compact reference publication."""
from pathlib import Path
import json,re
class OutputLimit(ValueError):pass
class OutputRoot:
 def __init__(self,root,limit):
  self.root=Path(root).resolve()
  if type(limit)is not int or limit<=0:raise ValueError('EXACT_POSITIVE_OUTPUT_LIMIT')
  self.limit=limit
 def target(self,relative):
  p=Path(relative)
  if p.is_absolute()or '..'in p.parts:raise ValueError('OUTPUT_RELATIVE_PATH_ONLY')
  p=self.root/p
  if not p.resolve().is_relative_to(self.root):raise ValueError('OUTPUT_ESCAPE_OR_SYMLINK')
  if any(x.is_symlink()for x in [p,*p.parents]if x.is_relative_to(self.root)):raise ValueError('OUTPUT_SYMLINK_FORBIDDEN')
  return p
 def used(self):
  if not self.root.exists():return 0
  files=list(self.root.rglob('*'))
  if any(x.is_symlink()for x in files):raise ValueError('OUTPUT_SYMLINK_FORBIDDEN')
  return sum(x.stat().st_size for x in files if x.is_file())
 def ensure(self,additional=0):
  if type(additional)is not int or additional<0:raise ValueError('EXACT_NONNEGATIVE_BYTE_ADDITION')
  used=self.used()
  if used+additional>self.limit:raise OutputLimit('WHOLE_OUTPUT_ROOT_PREWRITE_CAP')
  return used
 def write_bytes(self,relative,body):
  if type(body)is not bytes:raise ValueError('EXACT_BYTES_OUTPUT')
  p=self.target(relative)
  if p.exists():raise ValueError('PRESERVE_EXISTING_OUTPUT_ARTIFACT')
  # This includes actual_run, launcher logs and all control files under one root.
  self.ensure(len(body));p.parent.mkdir(parents=True,exist_ok=True)
  with p.open('xb')as f:f.write(body)
  return p
 def write_json(self,relative,value):
  body=(json.dumps(value,ensure_ascii=False,separators=(',',':'),allow_nan=False)+'\n').encode()
  return self.write_bytes(relative,body)
 def append_log(self,relative,line):
  if type(line)is not str:raise ValueError('EXACT_LOG_STRING')
  b=line.encode();p=self.target(relative);self.ensure(len(b));p.parent.mkdir(parents=True,exist_ok=True)
  with p.open('ab')as f:f.write(b)
 def publish(self,relative,*,artifacts,counts):
  """Return/save refs and scalar counts only, never returned rows/full component receipts."""
  refs=[]
  if type(counts)is not dict or any(type(k)is not str or type(v)is not int or v<0 for k,v in counts.items()):raise ValueError('SCALAR_COUNTS_ONLY')
  for ref in artifacts:
   if type(ref)is not dict or set(ref)!={'path','bytes','sha256'}:raise ValueError('EXACT_ARTIFACT_REFERENCE_ONLY')
   if type(ref['bytes'])is not int or ref['bytes']<0 or not re.fullmatch('[0-9a-f]{64}',ref['sha256']):raise ValueError('EXACT_ARTIFACT_PIN_TYPES')
   p=self.target(ref['path'])
   if not p.is_file()or p.stat().st_size!=ref['bytes']:raise ValueError('EXISTING_COMMITTED_ARTIFACT_SIZE_REQUIRED')
   refs.append(ref)
  result=dict(status='COMPACT_OUTPUT_REFERENCES_NOT_NUMERIC_ACCEPTANCE',artifacts=refs,counts=counts)
  self.write_json(relative,result)
  return result
