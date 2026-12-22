"""Execute generated annual publication/resume branch using saved rows only; no factor math."""
from pathlib import Path
from collections import Counter
from types import FunctionType,SimpleNamespace,CodeType
from uuid import uuid4
import ast,builtins,copy,dis,gzip,hashlib,importlib.util,json,os,shutil,sys
HERE=Path(__file__).resolve().parent;GOAL=HERE.parent;BASE=GOAL.parent;PIPE=BASE/'本地自动流水线_2026-12-03';NUM=BASE/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
def pin(p):
 b=Path(p).read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def checked(ref):assert pin(ref['path'])==ref,'SOURCE_PIN_DRIFT';return Path(ref['path'])
def doc(p):return json.loads(Path(p).read_bytes())
def save(p,x):
 with p.open('x')as f:json.dump(x,f,ensure_ascii=False,indent=2);f.write('\n')
 return pin(p)
def module(p,name):
 sp=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(sp);sys.modules[name]=m;sp.loader.exec_module(m);return m

def main():
 assert sys.argv[1:]==['storage','annual.publication'];plan=doc(HERE/'PLAN.json')
 for ref in plan['source_pins']+doc(HERE/'CODE_RELEASE.json')['pins']:checked(ref)
 daily=GOAL/'technical_daily_compact_assembly_candidate_v4';sys.path.insert(0,str(daily));frozen=module(daily/'adapter.py','_fixture_frozen_v4_builder');from assembly import CompactDays;from bounded_reader import Reader
 sys.path.insert(0,str(GOAL/'technical_stream_encode_candidate_v2'));from stream_encode import daily_class
 patch=module(GOAL/'technical_daily_tail_delete_fix_v1/patch.py','_fixture_frozen_tail_fix')
 sys.path.insert(0,str(PIPE/'technical_adapter/price265_full_native_adapter_v1'));sys.path.insert(0,str(PIPE/'tech265_capacity_checkpoint_wire_v2'));import compact;from wire_book import WireBook
 c=module(NUM/'C_技术265列式有界对照入口_v140/codec.py','_publication_original_codec');c.pa.set_cpu_count(2);c.pa.set_io_thread_count(2);core=module(NUM/'C_技术265六日固定参考边界修复_v127/calibrate.py','_publication_original_core')
 saved=[]
 with gzip.open(checked(plan['source']),'rb')as f:
  for line in f:saved.append(json.loads(line))
 del line
 assert len(saved)==316;native=109467;day='2024-12-31';catalog=doc(checked(plan['catalog']));catalog_pairs={(s['source_id'],k)for s in catalog['sources']for k in s['components']};assert len(catalog_pairs)==316
 window=c.Window(c.table_from_pin(plan['window'],'window',16<<20));coordinate=plan['window'];states=dict(Counter(r['status']for r in saved))
 annual_path=PIPE/'technical_adapter/price265_full_native_adapter_v1/annual.py';tree=ast.parse(annual_path.read_text());original_node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name=='run')
 original_ns={};exec(compile(ast.Module(body=[original_node],type_ignores=[]),str(annual_path),'exec'),original_ns);original_run=original_ns['run']
 results=[]
 for label,fixed,resume in [('broken',False,False),('fixed',True,False),('resume',True,True)]:
  root=HERE/('fixed'if resume else label);root.mkdir(exist_ok=resume);folder=root/'109467';folder.mkdir(exist_ok=resume)
  req=dict(chunk_days=4,rss_cap=1<<30,output_cap=256<<20,disk_reserve=8<<30);binding=dict(storage_fixture_only=True,native=native,source=plan['source']['sha256'],chunk_days=4)
  book=WireBook(c);reader=Reader(compact)
  # Existing precomputed row routing replaces only numerical calls. No source API/runtime exists.
  prefix=SimpleNamespace(rows=lambda *args:[r for r in saved])
  namespace=dict(KEY=c.KEY,PRODUCER=SimpleNamespace(clip=lambda *args:(None,[],{},{}),STC_PROFILE='fixture_unused'),MATCH=SimpleNamespace(candidate=SimpleNamespace(endpoint_scope=lambda *args:None)),core=core,codec=c,Book=WireBook,read_committed=reader,Path=Path,Counter=Counter,os=os,shutil=shutil,uuid4=uuid4)
  capture=[]
  def capture_compile(node,*args):capture.append(copy.deepcopy(node));return builtins.compile(node,*args)
  builder=FunctionType(frozen.bind.__code__,dict(frozen.bind.__globals__,compile=capture_compile),frozen.bind.__name__,frozen.bind.__defaults__,frozen.bind.__closure__)
  bound=(patch.bind(builder)if fixed else builder)(original_run);assert len(capture)==1
  generated=capture[0].body[0];loop=next(n for n in ast.walk(generated)if isinstance(n,ast.For)and ast.unparse(n.iter)=='order');guard=next(n for n in generated.body if isinstance(n,ast.FunctionDef)and n.name=='guard')
  # Same generated publication/resume block, including guard/readback/COMMIT/rename/cleanup.
  body=ast.parse('total=0\npublished=0\nresumed=0\npeak=0\nowned_blocks=[]\nncounts=Counter()\nopens=[]').body+[copy.deepcopy(guard),copy.deepcopy(loop)]+ast.parse('return dict(total=total,published=published,resumed=resumed,blocks=owned_blocks,states=dict(ncounts))').body
  fn=ast.FunctionDef(name='exercise',args=ast.arguments(posonlyargs=[],args=[],kwonlyargs=[],kw_defaults=[],defaults=[]),body=body,decorator_list=[]);ast.fix_missing_locations(fn)
  journal=HERE/(label+'.events.jsonl')
  def event(value):
   with journal.open('a')as f:f.write(json.dumps(value,sort_keys=True)+'\n')
  namespace.update(bound.__globals__);namespace.update(CompactDays=daily_class(CompactDays),read_committed=reader,KEY=c.KEY,PRODUCER=SimpleNamespace(clip=lambda *args:(None,[],{},{}),STC_PROFILE='fixture_unused'),MATCH=SimpleNamespace(candidate=SimpleNamespace(endpoint_scope=lambda *args:None)),core=core,codec=c,plan=catalog,PROFILE=plan['production_profile'],json=json,Path=Path,Counter=Counter,os=os,shutil=shutil,uuid4=uuid4,need=compact.need,req=req,folder=folder,out=root,days=[day],order=[0],native=native,catalog=catalog_pairs,book=book,win=window,member=coordinate,binding=binding,reference=None,batch=SimpleNamespace(NativePrefix=lambda *args:prefix),rt=None,api=None,slots=[],visible={},opens_={},provenance={},appointments=[],finite=[],recursive=[],apps={day:{}},boundary=None,cal=[],obs={},opening={},windows=[],pool=SimpleNamespace(require_scope=lambda *args:None),recalc=lambda *args,**kwargs:[],event=event,stop_after=None)
  for name in ['expected_grid','dir_size']:
   node=next(n for n in tree.body if isinstance(n,ast.FunctionDef)and n.name==name);exec(compile(ast.Module(body=[node],type_ignores=[]),str(annual_path),'exec'),namespace)
  exec(compile(ast.Module(body=[fn],type_ignores=[]),str(annual_path)+':ACTUAL_GENERATED_PUBLICATION_BRANCH_SAVED_ROWS_ONLY','exec'),namespace)
  def globals_in(code):
   result={ins.argval for ins in dis.get_instructions(code)if ins.opname=='LOAD_GLOBAL'}
   for child in code.co_consts:
    if isinstance(child,CodeType):result.update(globals_in(child))
   return result
  needed=globals_in(namespace['exercise'].__code__);missing=needed-set(namespace)-set(dir(builtins));assert not missing,('INCOMPLETE_FIXTURE_GLOBALS',sorted(missing))
  save(HERE/(label+'.GLOBAL_CLOSURE.json'),dict(required=sorted(needed),missing=[],original_profile=namespace['PROFILE'],runtime_plan=plan['catalog'],fixture_only=True))
  before={str(p):pin(p)for p in folder.glob('block_*/**/*')if p.is_file()}
  try:answer=namespace['exercise']()
  except UnboundLocalError as e:
   assert not fixed and 'tables'in str(e);pending=list(folder.glob('.block_pending_*'));assert len(pending)==1 and len(list(pending[0].glob('*.parquet')))==7 and not list(folder.glob('block_*')) and not list(pending[0].glob('COMMIT.json'))
   results.append(dict(case=label,expected_error='UnboundLocalError tables',seven_written_before_failure=True,commit_published=False));continue
  assert fixed and answer['total']==316 and answer['states']==states
  commit_path=folder/'block_000/COMMIT.json';cm=doc(commit_path);assert cm['canonical']==plan['canonical'] and cm['keys']==316 and cm['dates']==[day]
  assert not list(folder.glob('.daily_compact_*')),'SUCCESS_CANONICAL_SPOOL_CLEANED'
  if resume:assert answer['published']==0 and answer['resumed']==1 and all(pin(Path(p))==r for p,r in before.items()),'RESUME_EXACT_BYTES_NO_RECOMPUTE'
  else:assert answer['published']==1 and answer['resumed']==0
  cold=Reader(compact);wire_hash=hashlib.sha256();keys,hit=cold(c,cm,commit_path.parent,WireBook(c),window,absorb=True,visit=lambda row:wire_hash.update(c.fiscal.line(row)));assert len(keys)==316 and hit==states and wire_hash.hexdigest()==plan['canonical']
  results.append(dict(case=label,answer=answer,commit=pin(commit_path),canonical=cm['canonical'],whole_block_admission=cold.events,tail_fix_proof=bound._tail_delete_fix_proof,cleanup_after_publication=True))
 for ref in plan['source_pins']:checked(ref)
 result=dict(status='GENERATED_ANNUAL_TAIL_NEGATIVE_AND_PUBLISH_RESUME_CLEANUP_STORAGE_ONLY_PASS',pid=os.getpid(),cases=results,saved_rows=316,fixture_only_one_saved_day_no_factor_math=True,production_chunk_days_unchanged=4,full4day_factor_not_tested=True,new_factor_calls=0,publisher_applied=False)
 save(HERE/'RESULT.json',result);print(json.dumps(result,ensure_ascii=False))
if __name__=='__main__':main()
