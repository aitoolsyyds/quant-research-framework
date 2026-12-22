"""Existing one-row cold entry fixture: final compare is explicitly stubbed, never a full-scope pass."""
from pathlib import Path
from types import FunctionType,CodeType
import builtins,dis,gzip,hashlib,importlib.util,json,os,sys
H=Path(__file__).resolve().parent

def missing_globals(function):
 missing=[];seen=set()
 def visit(fn):
  if id(fn)in seen:return
  seen.add(id(fn));g=fn.__globals__;built=g.get('__builtins__',vars(builtins));built=vars(built)if not isinstance(built,dict)else built
  def code(c):
   for instruction in dis.get_instructions(c):
    if instruction.opname=='LOAD_GLOBAL':
     name=instruction.argval
     if name not in g and name not in built:missing.append([c.co_name,name])
     value=g.get(name)
     if isinstance(value,FunctionType)and '/Users/LOCAL_USER/Documents/项目/量化研究/'in value.__code__.co_filename:visit(value)
   for value in c.co_consts:
    if isinstance(value,CodeType):code(value)
  code(fn.__code__)
 visit(function);return missing

def run(a):
 a.preflight();_,_,E=a.services();q=a.doc(a.pin(a.G/'cross26_2012_bucket00_segments_v2/QUEUE.json'));job=q['jobs'][0];original_plan=a.doc(job['plan']);sourcepart=Path(job['directory'])/'output/part000.jsonl.gz'
 root=H/'entry_fixture';root.mkdir();source=root/'source';source.mkdir()
 with gzip.open(sourcepart,'rb')as f:line=f.readline()
 assert line and json.loads(line)['state']in ['HELD','FINITE','SOURCE_NULL']
 part=source/'part000.jsonl.gz';rank=source/'ranks000.json.gz';part.write_bytes(gzip.compress(line,mtime=0));rank.write_bytes(gzip.compress(b'{}',mtime=0));files=[a.pin(part),a.pin(rank)]
 fake=dict(offsets=[0],pairs=files);plan={k:original_plan[k]for k in ['scope','request','gold','shared_manifest','original_input_closure','producer','checker','rss_bytes','threads','output_bytes','source_pins']};plan.update(validated_groups=[dict(fixture_only=True)],expected_keys=1)
 changed,_=a.collector_source();site="receipt=ns['compare'](plan['request'],plan['gold'],out,target/'FULL_CHECK.json')";new="receipt=FIXTURE_COMPARE_BOUNDARY(ns,plan,out,target/'FULL_CHECK.json',ready)";assert changed.count(site)==1;fixture_source=changed.replace(site,new);assert fixture_source.replace(new,site)==changed
 observed={}
 def compare_boundary(ns,p,out,target,ready):
  assert not missing_globals(ns['compare']),'UNRESOLVED_ORIGINAL_COMPARE_GLOBALS'
  virtual=ns['pin'](out/'RESULT_READY.json');assert ns['doc'](virtual)is ready,'DOC_REF_VIRTUAL_METADATA'
  assert ns['doc'](p['request'])==a.doc(p['request']),'DOC_REAL_PIN_REFERENCE'
  try:ns['doc'](out/'RESULT_READY.json')
  except (TypeError,KeyError):pass
  else:raise AssertionError('ORIGINAL_DOC_PATH_MUST_NOT_BE_REF')
  observed.update(compare_global_closure_audited=True,doc_ref_vs_Path_contract_checked=True,virtual_ready_bound=True)
  return a.save(target,dict(status='FIXTURE_BOUNDARY_ONLY_NOT_ORIGINAL_FULL_COMPARE',full_keys=1,independent_samples=0,production_assertions_run=False))
 ns=dict(vars(E),ADMIT_GROUP=lambda p,item:fake,inventory=lambda r,offsets:({0:['fixture']},1),FIXTURE_COMPARE_BOUNDARY=compare_boundary)
 exec(compile(fixture_source,str(a.V/'execution.py')+':one_existing_row_fixture_no_final_assertions','exec'),ns);assert not missing_globals(ns['collect'])
 summary=ns['collect'](plan,root/'output');assert summary['composite']['keys']==1 and len(summary['source_member_mapping'])==2
 for mapping in summary['source_member_mapping']:
  assert mapping['original']['sha256']==mapping['merged']['sha256']and Path(mapping['original']['path']).stat().st_ino==Path(mapping['merged']['path']).stat().st_ino
 result=dict(status='REAL_COLLECTOR_COLD_ENTRY_FIXTURE_ONLY_NOT_FULL_SCOPE',pid=os.getpid(),source_part=a.pin(sourcepart),existing_rows_replayed=1,new_factor_computations=0,original_full_compare_run=False,source_admission_stubbed_only_in_fixture=True,full_compare_stubbed_only_in_fixture=True,all_other_collector_statements_same=True,observed=observed,summary=a.pin(root/'output/COMPOSITE_COLLECTION.json'))
 a.save(H/'FIXTURE_RESULT.json',result);return result
