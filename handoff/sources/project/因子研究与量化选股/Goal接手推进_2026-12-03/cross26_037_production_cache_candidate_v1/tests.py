"""Actual original producer/control and C47 miss with ARTIFICIAL small inputs; no market math."""
from pathlib import Path
from types import SimpleNamespace,MethodType
from datetime import datetime
from fractions import Fraction
import copy,json,os,sys,time,subprocess,ast,tempfile
import integration
T=integration.tx;HERE=integration.HERE;BASELINE=integration.BASELINE
sys.path.append(str(BASELINE))

def creator(source,task):
 sys.path.insert(0,str(integration.PIPE/'scheduler_v2'));from processes import process_identity
 pid=os.getpid();return dict(pid=pid,identity=list(process_identity(pid)),argv=list(sys.argv),runtime_argv=list(sys.orig_argv),task=task,scope=dict(kind='ARTIFICIAL_FIXTURE_ONLY'),program=T.pin(HERE/'tests.py'),code_release=T.pin(HERE/'CODE_RELEASE.json'),request=T.pin(source))
def fail(fn):
 try:fn()
 except (ValueError,AssertionError):return
 raise AssertionError('NEGATIVE_NOT_REJECTED')
def race_worker(root,which):
 root=Path(root);doc=json.loads((root/'template.json').read_bytes());source=root/('input'+which);doc['creator_contract']['input_pins']=[T.pin(source)];doc['creator']=creator(source,'ARTIFICIAL_RACE_'+which);(root/('candidate'+which+'.json')).write_bytes(T.blob(doc));(root/('ready'+which)).write_text(str(os.getpid()))
 until=time.monotonic()+15
 while not all((root/('ready'+i)).exists()for i in ['A','B']):
  if time.monotonic()>until:raise TimeoutError('ARTIFICIAL_BARRIER')
  time.sleep(.01)
 kind,ref,winner=T.publish(root/'published',T.digest(doc['key']),doc);(root/('result'+which+'.json')).write_text(json.dumps(dict(kind=kind,cache=ref,winner=winner,current=doc['creator']),ensure_ascii=False))

def fixture_compute(work):
 import numpy as np
 sys.path.insert(0,str(integration.PIPE/'other39_cross26'));producer=integration.load(integration.PIPE/'other39_cross26/run.py','_fixture_real_cross_producer');old=integration.load(BASELINE/'tests.py','_actual_c47_miss_fixture');ranked=old.M.ranked_compact
 plan=json.loads((HERE/'PLAN.json').read_bytes());r=json.loads(Path(plan['request']['path']).read_bytes());r['scope']=dict(bucket=1,candidates=3);cal=[dict(period_id=d,input_ready_at=d+'T21:00:00+00:00',close_at=d+'T20:00:00+00:00')for d in ['2011-01-04','2011-01-05']];axis=np.array([1,2,3]);mask=dict(observations=np.array([x['period_id']for x in cal]),state=np.ones((2,3),dtype='uint8'));roster=dict(dates=np.array([x['period_id']for x in cal]));source=work/'synthetic_input';source.write_text('ARTIFICIAL_THREE_MEMBERS_NO_REAL_QUOTES');ref=dict(path='ARTIFICIAL_REQUEST',bytes=0,sha256='ARTIFICIAL');capsule=dict(request=ref,origin='ARTIFICIAL',files=[]);counts=[];hooks=[]
 (work/'fake_shared').mkdir();(work/'fake_shared/INPUT_READY.json').write_text(json.dumps(capsule))
 class Context:
  def __init__(self,ids,calendar,pools,schedule,freq,**kw):
   self.ids=ids;self.cal=calendar;self.dto=dict(pools=pools);self.schedule=schedule;self.freq=freq;self.clock=lambda s:datetime.fromisoformat(s);self.refs={};self.unknown=[];self.known_nulls=set();self.max_clock=None;self.ref_limit=None;self.trace_nodes={};self.runtime=None
  def reset(self,day):self.schedule=self.schedules[day];self.signal=self.clock(self.schedule['signal_available_at']);self.refs={};self.unknown=[];self.known_nulls=set();self.max_clock=None;self.ref_limit=None
  def pool(self,t):self.unknown.append('ARTIFICIAL_UNKNOWN_POOL');return self.ids
 class Special:
  def __init__(self,ctx):
   self.ctx=ctx;self.ranks={};self.traces={};self.node_stats=[];self.sums={};self.prices={};self.ranked=MethodType(ranked,self)
  def value(self,short,who,t):
   counts.append((self.ctx.current_source_id,t,who))
   if short!='037':return Fraction(2,5)
   def leaf(q):self.ctx.refs['LEAF',q,t,'open']=t;self.ctx.known_nulls.add('SOURCE_NULL');return Fraction(1,7)
   a=self.ranked(T.LABELS[0],t,leaf).get(who);b=self.ranked(T.LABELS[1],t,leaf).get(who);return None if a is None or b is None else a+b
 class Market:
  def __init__(self,*a):self.row={f'SHARADAR:{i}':i for i in [1,2,3]}
  def for_dates(self,c):return None
 specs={x['source_id']:x for x in r['sources']};c=SimpleNamespace(request=lambda sid:specs[sid],daily=lambda ctx,sid,t:(Special(ctx),sid.split(':')[-1]),BASE=SimpleNamespace(rank=lambda values,pool:values));rt=SimpleNamespace(c=c);runtime=SimpleNamespace(RealContext=Context,trace_root=old.M.trace_root);overlay=SimpleNamespace(NativeRuntime=lambda:rt)
 pools=[dict(members=[f'SHARADAR:{n}'for n in [1,2,3]],expected_members=[f'SHARADAR:{n}'for n in [1,2,3]],known_at=x['input_ready_at'],bound=True,unknown_candidates=True,unknown_count=1,source_binding='ARTIFICIAL')for x in cal]
 def fake_doc(v):
  if v==r['input']['calendar']:return dict(calendar=cal)
  if v==r['input']['node_proofs']:return dict(nodes=[])
  return capsule
 def fake_npz(v):return roster if v==r['input']['reference_mask']else mask
 def fake_load(v,name):return runtime if v==r['code']['runtime']else overlay if v==r['code']['overlay']else SimpleNamespace()
 ns=vars(producer)|dict(header=lambda r:None,doc=fake_doc,npz=fake_npz,geometry=lambda *a:(axis,np.ones((2,3)),mask['state'],None,{x['period_id']:i for i,x in enumerate(cal)}),reference_pools=lambda *a:pools,Market=Market,load=fake_load,CAPS=producer.CAPS|dict(output_bytes=256<<20))
 adapter=integration.load(integration.V6/'adapter.py','_fixture_v6_adapter');original_code,extra,_=adapter.segment_compute(plan['original_producer'],[0]);plain=ns|extra;exec(original_code,plain);plain['compute'](r,ref,work/'fake_shared',work/'old');before_counts=list(counts);counts.clear()
 events=[]
 def install(op,ctx,req,cp):
  hooks.append(ctx.current_source_id);contract=dict(schema='C47_037_FULL_MISS_TRANSACTION_V1',source_id='FORMULAIC101:037',source_pins=[T.pin(BASELINE/'cache.py')],input_pins=[T.pin(source)],carrier_shape=[3,2,5],carrier_native_columns=[0,1,2],context_ids=ctx.ids,namespace_candidates=21052,full_reference_pool_confirmed=False,source_version='ARTIFICIAL',project_version='ARTIFICIAL',parameters={},variant_key='ARTIFICIAL',window_rule='ARTIFICIAL',calendar_order=[x['period_id']for x in cal],tie_order=ctx.ids,scope_policy='ARTIFICIAL_THREE_MEMBERS_ONLY');op.ranked=T.bind(op,op.ranked,work/'fixture_cache',contract,events,creator=creator(source,'ARTIFICIAL_ORIGINAL_RUN'),forbid_seed_period=None)
 code,extra,proof=integration.compiled_segment(plan|dict(offsets=[0]));candidate=ns|extra|dict(INSTALL_037=install);exec(code,candidate);candidate['compute'](r,ref,work/'fake_shared',work/'new');assert before_counts==counts and hooks==['FORMULAIC101:037']and proof['reverse_ast_exact']
 oldfiles={x.name:x.read_bytes()for x in(work/'old').glob('*.gz')};newfiles={x.name:x.read_bytes()for x in(work/'new').glob('*.gz')};assert oldfiles==newfiles and len(oldfiles)==2
 ready=json.loads((work/'new/SEGMENT_READY.json').read_text());assert ready['keys']==52 and ready['states']=={'FINITE':50,'HELD':2};assert len(events)==4 and all(x['creator']['pid']==os.getpid()for x in events)
 return dict(status='ORIGINAL_FULL_SOURCE_LOOP_GUARD_PAIR_PUBLICATION_EQUIVALENT_ARTIFICIAL_ONLY',keys=52,other25_keys=50,source037_keys=2,compressed_pairs_byte_exact=True,source_call_order_exact=True,hook_called_only037=True,fixture_candidate_axis_actual=3,full21052_namespace_tested=False,original_math_C47_ranked_used=True,actual_market_factor_calls=0)

def main():
 work=HERE/'fixture_v2';work.mkdir();publication=fixture_compute(work);race=work/'race';race.mkdir();(race/'published').mkdir();(race/'inputA').write_text('SAME_ARTIFICIAL_INPUT');(race/'inputB').write_bytes((race/'inputA').read_bytes());template=json.loads(next((work/'fixture_cache').glob('*.json')).read_bytes());template['creator_contract']['input_pins']=[T.pin(race/'inputA')]
 # Keep the same semantic key while both real test processes supply distinct equivalent creator paths.
 typed=T.unpack(template['key']);typed['contract']=T.semantic(template['creator_contract']);template['key']=T.pack(typed);(race/'template.json').write_bytes(T.blob(template));children=[]
 for which in ['A','B']:children.append(subprocess.Popen([sys.executable,'-B',str(HERE/'tests.py'),'worker',str(race),which]))
 exits=[child.wait(timeout=30)for child in children];assert exits==[0,0];results=[json.loads((race/('result'+i+'.json')).read_bytes())for i in ['A','B']];assert sorted(x['kind']for x in results)==['EQUIVALENT_FIRST_WINNER_RETAINED','ORIGINAL_FULL_MISS_PERSISTED'];assert results[0]['cache']==results[1]['cache'];winner=json.loads((race/'published'/(T.digest(template['key'])+'.json')).read_bytes());winning=[json.loads((race/('candidate'+i+'.json')).read_bytes())for i in ['A','B']if json.loads((race/('candidate'+i+'.json')).read_bytes())['creator']['pid']==winner['creator']['pid']];assert len(winning)==1 and T.blob(winner)==T.blob(winning[0]);assert winner['creator']['pid']in[child.pid for child in children]
 other=next(json.loads((race/('candidate'+i+'.json')).read_bytes())for i in ['A','B']if json.loads((race/('candidate'+i+'.json')).read_bytes())['creator']['pid']!=winner['creator']['pid']);assert other['creator_contract']['input_pins']!=winner['creator_contract']['input_pins'];T.equivalent_winner(winner,other)
 changed=copy.deepcopy(other);after=T.unpack(changed['after']);after['ctx']['max_clock']=datetime.fromisoformat('2099-01-01T00:00:00+00:00');changed['after']=T.pack(after);changed['after_sha256']=T.digest(changed['after']);fail(lambda:T.equivalent_winner(winner,changed));changed=copy.deepcopy(other);changed['creator_contract']['source_version']='DRIFT';fail(lambda:T.equivalent_winner(winner,changed))
 seedplan=json.loads((HERE/'PLAN.json').read_bytes());seed_hashes=[]
 for ref in seedplan['seed_pins']:
  doc=json.loads(T.checked(ref).read_bytes());T.validate_document(doc,doc['key'],doc['before'],doc['creator_contract']);assert 'creator'not in doc;seed_hashes.append(T.pin(ref['path']))
 assert seed_hashes==seedplan['seed_pins'];return dict(status='ARTIFICIAL_ORIGINAL_CODE_AND_REAL_TWO_PROCESS_RACE_FIXTURE_PASSED_NO_MARKET_MATH',publication=publication,race_child_pids=[child.pid for child in children],race_native_wait_exits=exits,equivalent_different_path_creator_firstwinner_preserved=True,full_after_clock_drift_rejected=True,source_drift_rejected=True,legacy_seed_schema_transition_compatible_and_bytes_unchanged=True,source_seed_pins=seed_hashes,real_factor_calls=0,full21052_namespace_tested=False,production_deployable=False)
if __name__=='__main__':
 if len(sys.argv)>1 and sys.argv[1]=='worker':race_worker(sys.argv[2],sys.argv[3])
 else:print(json.dumps(main(),ensure_ascii=False))
