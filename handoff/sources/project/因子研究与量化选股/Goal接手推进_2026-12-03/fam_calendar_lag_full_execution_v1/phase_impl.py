"""Reuse frozen v1 three phases; replace ONLY target slicing and independent oracle."""
from pathlib import Path
from types import ModuleType
import ast,json,hashlib,importlib.util
HERE=Path(__file__).resolve().parent;BASE=HERE.parent

def pin(path):
 path=Path(path).resolve();h=hashlib.sha256()
 with path.open('rb')as f:
  for b in iter(lambda:f.read(1048576),b''):h.update(b)
 return dict(path=str(path),bytes=path.stat().st_size,sha256=h.hexdigest())
def checked(ref):assert pin(ref['path'])==ref,ref['path'];return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_text())
def release():
 for ref in doc(HERE/'RELEASE.json')['pins'].values():checked(ref)
def plan():
 release();return doc(checked(doc(HERE/'RELEASE.json')['plan']))
def load_raw(selected_keys):
 path=BASE/'fam_calendar_lag_real_v1/run.py';tree=ast.parse(path.read_text())
 old=ast.parse('targets = targets[:limit]').body[0]
 found=[n for n in ast.walk(tree)if isinstance(n,ast.Assign)and ast.dump(n,include_attributes=False)==ast.dump(old,include_attributes=False)]
 assert len(found)==1,'ONE_EXACT_ORIGINAL_TARGET_SLICE'
 replacement=ast.parse('targets = _select_exact_targets(targets)').body[0]
 class Replace(ast.NodeTransformer):
  def visit_Assign(self,n):return ast.copy_location(replacement,n)if n is found[0]else self.generic_visit(n)
 tree=ast.fix_missing_locations(Replace().visit(tree))
 def select(rows):
  keys=[(r['native'],r['month'])for r in rows];assert len(keys)==len(set(keys))
  wanted=[tuple(x)for x in selected_keys];assert len(wanted)==len(set(wanted))
  by=dict(zip(keys,rows,strict=True));assert set(wanted)<=set(by)
  return [by[k]for k in wanted]
 m=ModuleType('_frozen_fam_raw_phase');m.__file__=str(path);m._select_exact_targets=select
 # Source original import oracle resolves locally only during module load; explicit
 # replacement below pins v2's unchanged independent oracle, never production math.
 exec(compile(tree,str(path)+':exact-key-slice-only','exec'),vars(m))
 oracle_path=BASE/'fam_calendar_lag_real_v2/oracle.py';spec=importlib.util.spec_from_file_location('_typed_independent_oracle_v2',oracle_path);oracle=importlib.util.module_from_spec(spec);spec.loader.exec_module(oracle);m.oracle=oracle
 return m

def validate_phase(batch,phase):
 folder=HERE/'runs'/batch['task'];keys=doc(checked(batch['keys']))['keys'];prepared=doc(folder/'PREPARED.json')
 assert prepared['bucket']==batch['bucket']and prepared['limit']==len(keys)and prepared['selected']==len(keys)
 expected=doc(checked(prepared['expected']))['cases'];checked(prepared['inputs'])
 assert [(r['native'],r['month'])for r in expected]==[tuple(k)for k in keys]
 if phase in ['compute','check']:
  made=doc(folder/'COMPUTED.json');assert made['prepared']==pin(folder/'PREPARED.json')and made['expected']==prepared['expected']and made['keys']==len(keys);checked(made['output'])
 if phase=='check':
  check=doc(folder/'CHECK.json');assert check['expected']==prepared['expected']and check['output']==made['output']and check['keys']==len(keys)and check['formal_credit']==0 and not check['final_factor_certified']
 return pin(folder/({'prepare':'PREPARED.json','compute':'COMPUTED.json','check':'CHECK.json'}[phase]))

def prepare_with_io_record(raw,batch,keys,folder):
 import pyarrow.parquet as pq
 events=[];oldpin,olddoc,oldlines=raw.pin,raw.doc,raw.lines;oldtable=pq.read_table
 def noted(kind,path,**extra):
  path=Path(path);events.append(dict(kind=kind,path=str(path),file_bytes=path.stat().st_size,**extra))
 def trackedpin(path):noted('FULL_FILE_HASH_READ',path);return oldpin(path)
 def trackeddoc(path):noted('JSON_METADATA_READ',path);return olddoc(path)
 def trackedlines(ref):
  noted('GZIP_STREAM_DECODE_REQUEST',ref['path'])
  yield from oldlines(ref)
 def trackedtable(path,*a,**kw):noted('PARQUET_FULL_TABLE_READ_REQUEST',path);return oldtable(path,*a,**kw)
 raw.pin,raw.doc,raw.lines=trackedpin,trackeddoc,trackedlines;pq.read_table=trackedtable
 try:raw.prepare(batch['bucket'],len(keys),folder)
 finally:raw.pin,raw.doc,raw.lines=oldpin,olddoc,oldlines;pq.read_table=oldtable
 with (folder/'IO_ACCOUNTING.json').open('x')as f:
  json.dump(dict(scope='Raw prepare source/input reads only; wrapper release hashing not included',events=events,full_hash_file_bytes=sum(e['file_bytes']for e in events if e['kind']=='FULL_FILE_HASH_READ'),repeated_bucket_inputs_reread_each_batch=True,parquet_file_bytes_are_requested_file_sizes_not_OS_IO_measurements=True,cache_reuse_claimed=False),f,ensure_ascii=False,indent=2)

def execute(phase,task):
 p=plan();batch=next(b for b in p['batches']if b['task']==task);keys=doc(checked(batch['keys']))['keys'];raw=load_raw(keys);folder=HERE/'runs'/task
 if phase=='prepare':folder.mkdir(parents=True,exist_ok=False);prepare_with_io_record(raw,batch,keys,folder)
 elif phase=='compute':validate_phase(batch,'prepare');raw.compute(folder)
 elif phase=='check':validate_phase(batch,'compute');raw.check(folder)
 else:raise ValueError(phase)
 validate_phase(batch,phase)
