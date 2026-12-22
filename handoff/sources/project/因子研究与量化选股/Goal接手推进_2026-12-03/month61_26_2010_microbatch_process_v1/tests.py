"""Real original binding/compiled closures + actual annual.produce partial/full/failure fixture; no math."""
from micro_context import *
from types import SimpleNamespace,FunctionType
from contextlib import nullcontext,ExitStack
from collections import Counter
import segment,dis,builtins,copy,os

def actual_binding():
 raw=(OLD/'entry.py').read_text();tree=ast.parse(raw);stop=next(i for i,n in enumerate(tree.body)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Tuple)and [getattr(x,'id',None)for x in t.elts]==['phase','scope']for t in n.targets));ns=dict(__file__=str(H/'entry.py'),__name__='_actual_original_imports_only');exec(compile(ast.Module(body=tree.body[:stop],type_ignores=[]),str(OLD/'entry.py')+':imports','exec'),ns)
 old=original();annual=ns['annual'];policy=annual.bound(old['execution_scope']);inventory=annual.bound(policy['inventory']);row=next(x for x in inventory['rows']if(x['bucket'],x['year'])==(26,2010));ns.update(scope=ID,bucket=26,year=2010,adoption=old['execution_scope'],policy=policy,inventory=inventory,row=row)
 start=next(i for i,n in enumerate(tree.body)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Tuple)and [getattr(x,'id',None)for x in t.elts]==['raw_pin','raw']for t in n.targets));end=next(i for i,n in enumerate(tree.body)if isinstance(n,ast.Assign)and any(isinstance(t,ast.Name)and t.id=='loaded'for t in n.targets));exec(compile(ast.Module(body=tree.body[start:end+1],type_ignores=[]),str(OLD/'entry.py')+':same_actual_binding_no_produce','exec'),ns);return ns['annual'],ns['loaded']

def fixture(annual,root,initial,mode):
 root.mkdir();out=root/'output';(out/'baseline').mkdir(parents=True);attempt=root/'attempt';attempt.mkdir();plan=dict(exact_scope=dict(keys=9,source_ids=['ARTIFICIAL:s'],canonical_keys_sha256='ARTIFICIAL_FULL_AXIS'),phase_keys={'H1':{'microbatches':[dict(sequence=i,keys=k,expected_canonical_key_sha256='K'+str(i))for i,k in enumerate([3,2,4],1)]}})
 def commit(i):
  tag=f'H1_{i:02d}';node=plan['phase_keys']['H1']['microbatches'][i-1];d=out/'baseline'/tag;d.mkdir();save(d/'commit.json',dict(part=tag,keys=node['keys'],key_sha256=node['expected_canonical_key_sha256'],identity='ARTIFICIAL_I',complete_wire_match=True))
 for i in range(1,initial+1):commit(i)
 before=segment.existing(out,plan);scope='ARTIFICIAL_PUBLICATION_ONLY';env=dict(identity='ARTIFICIAL_LOGICAL',task=scope);fakepin=dict(path='ARTIFICIAL',bytes=0,sha256='ARTIFICIAL');prepared=fakepin;chooser=dict(expected_ready=fakepin,input_acceptance={'sha256':'ARTIFICIAL'})
 def phase(*args):
  if initial<3:commit(initial+1)
  return dict(pid=os.getpid(),identity='ARTIFICIAL_I',counts=dict(new_keys=0 if initial==3 else plan['phase_keys']['H1']['microbatches'][initial]['keys'],skipped_existing_keys=sum(x['keys']for x in before)))
 if mode=='failure':
  real=phase
  def phase(*args):r=real(*args);r['counts']['new_keys']+=1;return r
 class RX:
  def register(self,*a):pass
 runner=SimpleNamespace(CAP={'disk':0},OWNED_OUTPUT_CAP=1<<20,A73=Path('ARTIFICIAL_A73'),PREPARE_SHA='ARTIFICIAL',pa=SimpleNamespace(set_cpu_count=lambda n:None,set_io_thread_count=lambda n:None),exclusive=lambda p:nullcontext(),Inputs=RX,observe_io=lambda *a:(None,{'control':0}),ExitStack=ExitStack,record_run_failure=lambda *a:nullcontext(),frozen_context=lambda *a:(None,None,None,None,None,None),calculation_engine=lambda *a:SimpleNamespace(catalog={'ARTIFICIAL:s':{}}),real_packet=lambda *a:({},[],{},{},{},{}),close_cache=lambda *a:None,run_phase=phase,save=save,publish=lambda path,raw:None)
 # Actual original produce body with only the reviewed partial hook; original complete-set function retained.
 fn,proof=segment.transform(annual.produce,'produce');ns=annual.produce.__globals__.copy();ns.update(shutil=SimpleNamespace(disk_usage=lambda p:SimpleNamespace(free=1<<40)),module=lambda *a:None,attempt_stamp=lambda *a:(attempt,{'pid':os.getpid(),'fixture':True}),owned_control=lambda path,val:fakepin,doc=lambda p:(doc(p),pin(p)),SEGMENT_PARTIAL=lambda *args:segment.partial(*args,before=before))
 ns['committed_set']=FunctionType(annual.committed_set.__code__,ns);exec(compile(ast.Module(body=[fn],type_ignores=[]),str(annual.__file__)+':fixture_partial_control_only','exec'),ns)
 # Exhaustively audit original literal dictionary accesses for this metadata fixture.
 schema=dict(plan=plan,exact=plan['exact_scope'],env=env,chooser=chooser,policy={'code':{'checkpoint':fakepin}})
 for access in ast.walk(fn):
  if isinstance(access,ast.Subscript):
   cursor=access
   while isinstance(cursor,ast.Subscript)and isinstance(cursor.slice,ast.Constant):cursor=cursor.value
   if isinstance(cursor,ast.Name)and cursor.id in schema:eval(compile(ast.Expression(access),'<frozen_literal_schema_only>','eval'),{},schema)
 try:ns['produce'](scope,out,env,fakepin,schema['policy'],(runner,plan,prepared,chooser,None))
 except AssertionError:
  assert mode=='failure'and not(attempt/'SEGMENT_READY.json').exists()and not(attempt/'RESULT_READY.json').exists();return dict(mode=mode,expected_rejection=True,source_proof=proof)
 assert mode!='failure'
 if initial==1:assert(attempt/'SEGMENT_READY.json').is_file()and not(attempt/'RESULT_READY.json').exists();assert doc(attempt/'SEGMENT_READY.json')['full_scope_complete']is False
 else:assert(attempt/'RESULT_READY.json').is_file()and not(attempt/'SEGMENT_READY.json').exists();assert doc(attempt/'RESULT_READY.json')['key_count']==9
 return dict(mode=mode,partial=(initial==1),full_ready=(initial!=1),source_proof=proof,formula_calls=0)

def loop_fixture(runner):
 fn,_=segment.transform(runner.run_phase,'phase');outer=next(n for n in ast.walk(fn)if isinstance(n,ast.For)and ast.unparse(n.iter)=='schedule');outer=copy.deepcopy(outer);inner=outer.body[0];assert isinstance(inner,ast.For)
 # Retain exact original inserted boundary/tag/final/skip branch; stand-in publishing only for a control fixture.
 assert isinstance(inner.body[0],ast.If)and len(inner.body)>=5;inner.body=inner.body[:4]+ast.parse("calls.append(tag)\nprogress.setdefault('committed',[]).append(tag)").body
 code=compile(ast.fix_missing_locations(ast.Module(body=[outer],type_ignores=[])),'<original_control_loop_only_no_factor>','exec')
 for old,expected in [({},['H1_01']),({'H1_01':{'keys':1}},['H1_02']),({'H1_01':{'keys':1},'H1_02':{'keys':1},'H2_01':{'keys':1}},[])]:
  ns=dict(schedule=['H1','H2'],plan={'phase_keys':{'H1':{'microbatches':[{'sequence':1},{'sequence':2}]},'H2':{'microbatches':[{'sequence':1}]}}},progress={},SEGMENT_MAX_NEW=1,existing=old,counts=Counter(),d0=Path('ARTIFICIAL'),calls=[]);exec(code,ns);assert ns['calls']==expected
 return True

def main():
 p=metadata();failures();annual,loaded=actual_binding();runner=loaded[0];assert loaded[1]==doc(OUT/'plan.json');assert Path(sys.modules['common'].__file__).resolve()==PIPE/'month61_first_batch_adoption_v1/common.py';loop_fixture(runner)
 root=H/'fixture7';root.mkdir();cases=[fixture(annual,root/name,initial,mode)for name,initial,mode in [('partial',1,'partial_success'),('last_part',2,'remaining_one_part_fullset'),('all_set',3,'already_fullset_no_math'),('failure',1,'failure')]]
 controller=load(H/'run.py','_owned_microbatch_controller')
 node,_=job(ID,3);valid=dict(phase='compute',native_exit=0,supervisor_exit=0,peak_group_rss_sampled=0);controller.receipt_limits(valid,node,'compute');rejects=[]
 for name,changed in [('rss',valid|{'peak_group_rss_sampled':(2<<30)+1}),('phase',valid|{'phase':'check'}),('exit_bool',valid|{'native_exit':False}),('exit_float',valid|{'native_exit':0.0}),('peak_float',valid|{'peak_group_rss_sampled':0.0}),('negative_peak',valid|{'peak_group_rss_sampled':-1})]:
  try:controller.receipt_limits(changed,node,'compute')
  except AssertionError:rejects.append(name)
  else:raise AssertionError('READER_DID_NOT_REJECT:'+name)
 budget=load(H/'micro_budget.py','_actual_cumulative_budget');account=budget.account(3);assert len(account['records'])==2 and account['charged_seconds']>80 and account['remaining_seconds']==3600-account['charged_seconds']
 worker=SimpleNamespace(phase='compute',deadline=15000.0);budget.tighten(worker,3600,account['remaining_seconds']);assert worker.deadline==15000-3600+account['remaining_seconds']
 checkworker=SimpleNamespace(phase='check',deadline=15000.0);budget.tighten(checkworker,3600,account['remaining_seconds']);assert checkworker.deadline==15000
 synthetic=root/'budget';folder=synthetic/'attempts'/ID;folder.mkdir(parents=True)
 for index in [1,2]:
  f=folder/f'compute-{index:03d}';f.mkdir();original_folder=STATE/'attempts'/ID/f'compute-{index:03d}';e=doc(original_folder/'exit.json')|{'wall_seconds':1800.0};save(f/'exit.json',e);save(f/'worker_launched.json',doc(original_folder/'worker_launched.json'))
 fake_account=FunctionType(budget.account.__code__,budget.account.__globals__|{'STATE':synthetic})
 try:fake_account(3,require_remaining=True)
 except AssertionError as e:assert str(e)=='LOGICAL_COMPUTE_AGGREGATE_BUDGET_EXHAUSTED_NO_SPAWN'
 else:raise AssertionError('EXHAUSTED_BUDGET_NOT_REJECTED')
 proof=segment.install(annual,runner,OUT,loaded[1]);assert len(proof['before'])==4 and sum(x['keys']for x in proof['before'])==7198
 for f in [runner.run_phase,annual.produce]:
  def check(c):
   for i in dis.get_instructions(c):
    if i.opname=='LOAD_GLOBAL':assert i.argval in f.__globals__ or hasattr(builtins,i.argval),i.argval
   for x in c.co_consts:
    if isinstance(x,type(c)):check(x)
  check(f.__code__)
 for row in p['segments']:job(ID,row['index']);assembled(row['index'])
 result=dict(status='REAL_ORIGINAL_BINDING_PARTIAL_FULLSET_FAILURE_AND_CODE_CLOSURE_NO_FACTOR_PASS',cases=cases,actual_original_run_phase_reverse_ast=True,actual_original_annual_produce_reverse_ast=True,actual_import_and_owned_binding=True,compiled_runtime_global_closure=True,reader_rejected=rejects,cumulative_budget_includes_two_real_old_failures=account,exhausted_budget_rejected_before_spawn=True,remaining_worker_deadline_tightened=True,check_budget_independent=True,one_original_new_part_limit=True,retained_keys=7198,remaining_keys=21899,segments=13,real_formula_calls=0,new_scope_compute_started=False)
 save(H/'TEST_RESULT.json',result);print(json.dumps(result))
if __name__=='__main__':main()
