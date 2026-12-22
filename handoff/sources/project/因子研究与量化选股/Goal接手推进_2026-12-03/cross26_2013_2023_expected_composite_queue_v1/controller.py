"""Versioned source-address bridge; original oracle math and promotion assertions."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys,os,fcntl,time,ast
H=Path(__file__).resolve().parent;G=H.parent;Q=G/'cross26_2021_2023_input_queue_candidate_v1';YEARS=tuple(map(str,range(2013,2024)))
def load(p,n):
 s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m
M=load(G/'cross26_composite_input_adoption_candidate_v1/mapping.py','_frozen_composite_input_for_expected');C=M.C;pin,checked,need=C.pin,C.checked,C.need
O=load(G/'cross26_expected11_observation_adapter_v1/observer.py','_narrow_native_json_reader_composite')
def reuse(fn,extra):return FunctionType(fn.__code__,fn.__globals__|extra,fn.__name__,fn.__defaults__,fn.__closure__)
# Only live new3 input receipts get the narrowly bounded non-atomic JSON reader.
input_failure_new=reuse(C.input_failure,dict(Q=Q,YEARS=('2021','2022','2023'),doc=lambda p:O.read(p,Q)))
child_snapshot=reuse(C.child_snapshot,dict(Q=Q,YEARS=('2021','2022','2023'),doc=lambda p:O.read(p,Q)))
phase_supervisor=C.phase_supervisor

def doc(p):return json.loads(Path(p).read_text())
def atomic(p,r):return C.E.atomic(p,r)
def source(y):need(y in YEARS,'FIXED11_YEARS');return C.P/y/'bucket_00'
def output(y):source(y);return H/'years'/y

def verify():
 for ref in doc(H/'RELEASE.json')['pins']:checked(ref)
 M.controls()
def admission(y):
 a=M.admission(y)
 if 'status'in a and a['status']=='PENDING_NEW_NATIVE_INPUT_NO_FAKE_HASH':return None
 cp=a.get('capsule')or a['source']['capsule'];qa=a.get('input_qa')or a['source']['input_qa'];return dict(mapping=a,capsule=cp,input_qa=qa)

def wait_input(y,deadline):
 start=time.monotonic();binding=doc(H/'INPUT_OWNER_BINDING.json')
 while True:
  a=admission(y)
  if a:return a
  input_failure_new();need(time.monotonic()<deadline and time.monotonic()-start<=14400,'BOUNDED_NEW_INPUT_WAIT_EXPIRED');need(C.owner_live(binding),'NEW_INPUT_OWNER_ENDED_WITHOUT_ACCEPTANCE');child_snapshot(binding);time.sleep(15)

def prepared_source(y,a):
 r,b=C.E.verify_metadata(y);samples=doc(source(y)/'PRESPECIFIED_SAMPLES.json');need(samples['sample_count']==len(samples['samples']) and not samples['production_factor_results_opened'],'ORIGINAL_FULL_SAMPLE_PLAN');raw=(source(y)/'build_expected.py').read_text();text=raw
 changes=[('SCOPE=HERE',f'SCOPE=Path({str(source(y))!r})'),("MARKET=HERE/'shared_market'",f'MARKET=Path({str(Path(a["capsule"]["path"]).parent)!r})')]
 for old,new in changes:need(text.count(old)==1,'EXACT_ORACLE_ADDRESS_SITE');text=text.replace(old,new)
 # All original function/class definitions including Oracle are byte-AST unchanged.
 defs=lambda s:[ast.dump(n,include_attributes=False)for n in ast.parse(s).body if isinstance(n,(ast.FunctionDef,ast.ClassDef))]
 need(defs(raw)==defs(text),'ORACLE_DEFINITIONS_UNCHANGED');need('FINITE_CASE_REQUIRES_EXACT_LITERAL_AND_RAW_FIELD_INDEPENDENT_READBACK_BEFORE_ADOPTION'in text,'ORIGINAL_FINITE_REJECTION')
 return r,b,samples,text,changes

def prepare_builder(y,a):
 r,b,samples,text,changes=prepared_source(y,a);out=output(y);out.mkdir(parents=True,exist_ok=True);p=out/'build_expected.py';binding=dict(year=y,source_builder=pin(source(y)/'build_expected.py'),request=pin(source(y)/'REQUEST.json'),sample_plan=pin(source(y)/'PRESPECIFIED_SAMPLES.json'),input_mapping=a,edits=changes,oracle_definitions_AST_unchanged=True)
 if p.exists():need(p.read_text()==text and doc(out/'SOURCE_BINDING.json')==json.loads(json.dumps(binding)),'EXACT_FROZEN_BUILDER_BINDING')
 else:
  p.write_text(text);atomic(out/'SOURCE_BINDING.json',binding)
 return samples

def argv(y,k):return [str(C.PY),'-B','-u',str(output(y)/'build_expected.py')]if k=='expected'else[str(C.PY),'-B','-u',str(H/'recover.py'),k,y]
def task(y):source(y);return f'cross26.{y}.bucket00.expected.composite'
def native(y,k):
 d=output(y)/'native'/task(y);l=doc(d/(k+'.launch.json'));e=doc(d/(k+'.exit.json'));need(l['argv']==argv(y,k) and l['rss_cap']==1<<30 and e['source']=='OWN_SUBPROCESS_WAIT' and e['native_exit']==0 and e['reason']is None and e['pid']==l['pid'] and e['identity']==l['identity'] and e['peak_sampled_rss']<=1<<30,'EXACT_COMPOSITE_EXPECTED_NATIVE0');return dict(launch=pin(d/(k+'.launch.json')),exit=pin(d/(k+'.exit.json')))

def promotion_function(y,a):
 entry=C.E.load(C.P/'entry.py','_original_ns1_promotion_composite_'+y);raw=Path(entry.__file__).read_text();f=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef)and n.name=='promote_expected');text=ast.get_source_segment(raw,f);changes=[]
 replacements=[("own/'build_expected.py'","OUTPUT/'build_expected.py'"),("own/'INPUT_QA.json'",'INPUT_QA'),("own/'shared_market/INPUT_READY.json'",'CAPSULE'),("own/'EXPECTED_CANDIDATE.json'","OUTPUT/'EXPECTED_CANDIDATE.json'"),("own/'GOLD_READY.json'","OUTPUT/'GOLD_READY.json'")]
 for old,new in replacements:
  count=text.count(old);need(count>0,'EXACT_PROMOTION_ADDRESS_PRESENT');text=text.replace(old,new);changes.append((old,new,count))
 class Reverse(ast.NodeTransformer):
  def visit_Name(self,n):
   if n.id=='OUTPUT':return ast.copy_location(ast.Name(id='own',ctx=ast.Load()),n)
   if n.id in ['INPUT_QA','CAPSULE']:return ast.copy_location(ast.parse("own/'INPUT_QA.json'" if n.id=='INPUT_QA' else "own/'shared_market/INPUT_READY.json'",mode='eval').body,n)
   return n
 inverse=Reverse().visit(ast.parse(text));ast.fix_missing_locations(inverse)
 need(ast.dump(inverse,include_attributes=False)==ast.dump(ast.parse(ast.get_source_segment(raw,f)),include_attributes=False),'ALL_PROMOTION_ASSERTIONS_UNCHANGED')
 ns=vars(entry)|dict(OUTPUT=output(y),INPUT_QA=Path(a['input_qa']['path']),CAPSULE=Path(a['capsule']['path']));exec(compile(text,str(entry.__file__)+':address_only_composite','exec'),ns);return ns['promote_expected'],changes

def dispatch(k,y):
 verify();need(k=='promotion' and y in YEARS,'PROMOTION_ONLY_NO_FACTOR');a=admission(y);need(a is not None,'INPUT_NOT_ACCEPTED');prepare_builder(y,a);n=native(y,'expected');f,changes=promotion_function(y,a);result=f(source(y),n['launch'],n['exit']);atomic(output(y)/'PROMOTION_ADDRESS_BINDING.json',dict(year=y,changes=changes,input_mapping=a,gold=result,original_assertions_reverse_AST_exact=True));return result

def adopted(y,a):
 out=output(y);g=doc(out/'GOLD_READY.json');samples=doc(source(y)/'PRESPECIFIED_SAMPLES.json');n={k:native(y,k)for k in ['expected','promotion']};need(g['independent_launch']==n['expected']['launch'] and g['independent_exit']==n['expected']['exit'] and g['input_capsule']==a['capsule'] and g['input_qa']==a['input_qa'] and g['request']==pin(source(y)/'REQUEST.json') and g['adapter']==pin(out/'build_expected.py') and g['sample_plan']==pin(source(y)/'PRESPECIFIED_SAMPLES.json'),'EXACT_NEW_GOLD_INPUT_SOURCE_NATIVE_BINDING');need(g['sample_count']==len(g['values'])==samples['sample_count'] and {tuple(x['key'])for x in g['values']}=={tuple(x['key'])for x in samples['samples']} and g['finite_arithmetic_cases']==0,'ORIGINAL_GOLD_SET_FINITE_GATE');return dict(year=y,status='INDEPENDENT_COMPOSITE_EXPECTED_PROMOTION_NATIVE0_WAIT_ROOT_NOT_FACTOR',gold=pin(out/'GOLD_READY.json'),candidate=pin(out/'EXPECTED_CANDIDATE.json'),sample_count=g['sample_count'],planned_keys=samples['full_output_keys'],native=n,input_mapping=a,formal_credit=0)

def run_year(y,deadline):
 a=wait_input(y,deadline);prepare_builder(y,a);out=output(y);receipt=out/'ACCEPTED_EXPECTED.json'
 if receipt.exists():result=adopted(y,a);need(doc(receipt)==result,'COMPOSITE_EXPECTED_REPLAY_DRIFT');return pin(receipt)
 if(out/'GOLD_READY.json').exists():return atomic(receipt,adopted(y,a))
 need(not(out/'native').exists() and not(out/'EXPECTED_CANDIDATE.json').exists(),'PARTIAL_OR_FAILED_EXPECTED_NO_RETRY');sup=phase_supervisor(G/'fiscal_partial_recovery/supervise.py');sup.HERE=out
 for k in ['expected','promotion']:sup.EXACT_ARGV=argv(y,k);sup.phase(task(y),k);native(y,k)
 return atomic(receipt,adopted(y,a))

def preflight():
 verify();ready=[];b=doc(H/'INPUT_OWNER_BINDING.json')
 for y in YEARS:
  C.E.geometry(y);a=admission(y)
  if a:prepared_source(y,a);promotion_function(y,a);ready.append(y)
 input_failure_new();return dict(status='COMPOSITE11_EXPECTED_ADDRESS_PREFLIGHT_NOT_ORACLE_PASS',ready_input_years=ready,new_input_owner_live=C.owner_live(b),old_failed_queue_preserved=True,oracle_calls=0,factor_calls=0)

def main():
 need(sys.argv[1:]in [['preflight'],['run']],'EXPLICIT_COMPOSITE_QUEUE_MODE');p=preflight()
 if sys.argv[1]=='preflight':print(json.dumps(p));return
 with(H/'queue.lock').open('a')as lock:
  fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);need(not(H/'FAILED.json').exists(),'FAILED_QUEUE_NO_RETRY');deadline=time.monotonic()+86400;done=[]
  for k in ['OMP_NUM_THREADS','OPENBLAS_NUM_THREADS','MKL_NUM_THREADS','VECLIB_MAXIMUM_THREADS','NUMEXPR_NUM_THREADS','ARROW_NUM_THREADS']:os.environ[k]='2'
  try:
   for y in YEARS:need(time.monotonic()<deadline,'WHOLE_QUEUE_BOUND');done.append(run_year(y,deadline))
   result=dict(status='ALL11_COMPOSITE_INPUT_INDEPENDENT_EXPECTED_PROMOTION_NATIVE0_WAIT_ROOT_NOT_FACTOR',years=done,formal_credit=0)
   if(H/'TERMINAL.json').exists():need(doc(H/'TERMINAL.json')==result,'COMPOSITE_TERMINAL_REPLAY_DRIFT')
   else:atomic(H/'TERMINAL.json',result)
  except BaseException as e:atomic(H/'FAILED.json',dict(error=repr(e),completed=done,retry=False,formal_credit=0));raise
if __name__=='__main__':main()
