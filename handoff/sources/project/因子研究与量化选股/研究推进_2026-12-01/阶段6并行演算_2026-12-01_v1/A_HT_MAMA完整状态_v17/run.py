"""Frozen public state machine tested against independent full recurrence and source C.
No source-table or v16 cache reads; only the already accepted fixed3 small packet.
"""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,hashlib,importlib.util,time,os,resource,math,collections
from decimal import Decimal as D
from datetime import datetime,timezone
from dataclasses import asdict
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parent;Q=H/'public_review';A=P/'A_剩余18与非close接口_v6';R=P.parents[1]
sys.path.insert(0,str(Q));from full_state import compute as engine
from reference_full import compute as independent

def put(p,x):
 p=H/p;p.parent.mkdir(parents=True,exist_ok=True);p.write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def mod(name,p):s=importlib.util.spec_from_file_location(name,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def main():
 c=json.loads((H/'contract.json').read_text());ready=json.loads((H/'READY.json').read_text());pub=json.loads((H/'PUBLIC_CODE_READY.json').read_text())
 for b in c['input_pins']+ready['core_files']+pub['files']:assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256']
 assert not(H/'started.json').exists();t0=time.monotonic();log=(H/'run.log').open('x',buffering=1)
 def say(x):s=json.dumps(x,default=str);print(s,flush=True);log.write(s+'\n')
 put(Path('started.json'),{'PID':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')],'READY_sha256':sha(H/'READY.json')});say({'stage':'START','PID':os.getpid(),'profile':c['profile_version']})
 native=mod('v17_frozen_native',A/'native.py');definitions=native.C
 ids={'MAMA':['TALIB::MAMA'],'HT':['TALIB::HT_DCPHASE','TALIB::HT_SINE','TALIB::HT_TRENDMODE']}
 def tol(key,v):return(D('1e-8')+D('1e-9')*abs(v))if key.startswith('HT_')else D('1e-12')+D('1e-10')*abs(v)
 def validate(x,kind,tag):
  r=engine(x,kind,progress=lambda m:say({'stage':'ENGINE_PROGRESS','tag':tag,**m}));reference=independent(x,kind);assert len(r['outputs'])==len(reference);comparisons=[];nativelimits=[];ref_fail=[];certs=collections.Counter()
  for sid in ids[kind]:
   name=sid.split('::')[1];b,nv=native.call(sid,x);assert b==r['lookback']and len(nv)==len(reference)
   for index,(row,rr,nrow)in enumerate(zip(r['outputs'],reference,nv),b):
    assert row['ordinal']==rr['ordinal']==index
    for j,(value,answer,source)in enumerate(zip(row[name],rr[name],nrow)):
     certs[name+':'+value['status']]+=1;ok=None
     if value['raw']is not None and answer is not None:
      if name=='HT_TRENDMODE':ok=value['raw']==answer
      else:ok=abs(D.from_float(value['raw'])-answer)<=tol(name,answer)
      if not ok:ref_fail.append({'source_id':sid,'ordinal':index,'output':j,'project':value['raw'],'reference220':str(answer)})
     native_ok=None
     if answer is not None:
      native_ok=(source==answer)if name=='HT_TRENDMODE'else abs(D.from_float(source)-answer)<=tol(name,answer)
      if not native_ok:nativelimits.append({'source_id':sid,'ordinal':index,'output':j,'native':source,'reference220':str(answer),'project_raw':value['raw'],'project_status':value['status']})
     comparisons.append({'source_id':sid,'ordinal':index,'output':j,'project_certificate':value,'independent220':str(answer)if answer is not None else None,'project_vs_independent_pass':ok,'original_native':source,'native_vs_math_pass':native_ok,'native_N_does_not_feed_project':True})
  return r,comparisons,nativelimits,ref_fail,dict(certs)
 fixtures={'wave':[100+math.sin(i*.17)*5+math.cos(i*.047)*3+i*.013 for i in range(180)],'up':[float(i+1)for i in range(180)],'down':[float(200-i)for i in range(180)],'flat':[7.]*180,'zero':[0.]*180,'alternating':[10.+(2 if i%2 else-1)for i in range(150)],'high_offset':[1e15+float((i%17)*2)+i*.25 for i in range(150)],'gapless_jump':[2. if i<60 else 200. if i<100 else 3. for i in range(150)],'tiny_units':[1e-20*(2+math.sin(i*.17))for i in range(180)]};art=[]
 for label,x in fixtures.items():
  for kind in ['MAMA','HT']:
   tag='artificial:'+label+':'+kind;say({'stage':'TRAJECTORY_START','tag':tag,'rows':len(x)});r,comp,limits,fail,cnts=validate(x,kind,tag);put(Path('artificial')/(label+'_'+kind+'.json'),{'input_is_pure_artificial':True,'input_values':x,'full_state':r,'comparisons':comp,'native_math_differences':limits,'project_reference_failures':fail});art.append({'fixture':label,'kind':kind,'status_counts':cnts,'native_math_differences':len(limits),'project_reference_failures':len(fail),'project_and_source_distinct':True});say({'stage':'ARTIFICIAL_COMPLETE',**art[-1]})
 put(Path('artificial_summary.json'),art)
 # Actual Stage5 field qualifications precede the only old small price-packet decode.
 sd=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(sd));reader=mod('v17_stage5_reader',sd/'reader.py').Stage5Reader();identity=reader.guard_identity();guards=[]
 for sid in sum(ids.values(),[]):
  d=reader.read_for_use(sid,'inReal',purpose='stage6_numeric_validation',**identity,binding={'fields':['stocks.close']},stage5_approval=c['stage5_approval']);assert d.allowed;guards.append(asdict(d))
 put(Path('runtime_guards.json'),{'before_decode':True,'decisions':guards});say({'stage':'GUARDS_ALLOWED_BEFORE_PACKET'})
 pa.set_cpu_count(2);raw=Path(c['input']['path']).read_bytes();assert hashlib.sha256(raw).hexdigest()==c['input']['sha256'];tab=pq.read_table(pa.BufferReader(raw),columns=['native_security_id','session_date','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']);rows=tab.to_pylist();assert len(rows)==17367;gate=mod('v17_original_input_status',P/'A_复合时序与Hilbert组件_v5/input_checks.py');score=datetime.fromisoformat(c['score_at']);real=[];real_comp=[];real_fails=[]
 for pid in c['fixed_IDs']:
  seq=sorted((r for r in rows if r['native_security_id']==pid),key=lambda r:r['session_date'])
  for cfg in c['state_starts']:
   w=[r for r in seq if str(r['session_date'])[:10]>=cfg['start']]
   for kind in ['MAMA','HT']:
    status=gate.status(definitions[ids[kind][0]],w,score)
    if status!='VALID':
     for sid in ids[kind]:real.append({'source_id':sid,'native_security_id':pid,'seed_version':cfg['version'],'status':status,'rows':len(w),'raw':None,'score_at':c['score_at']})
     say({'stage':'REAL_PREFIX_RETAINED','id':pid,'kind':kind,'version':cfg['version'],'status':status});continue
    x=[r['close']for r in w];tag='real:'+str(pid)+':'+cfg['version']+':'+kind;r,comp,limits,fail,cnts=validate(x,kind,tag)
    for cr in comp:cr.update(native_security_id=pid,seed_version=cfg['version'],date=w[cr['ordinal']]['session_date'],source_ordinal=w[cr['ordinal']]['parquet_physical_ordinal'],assumed_available_at=w[cr['ordinal']]['assumed_available_at'],published_at=None,available_at=None)
    put(Path('real_execution')/(kind+'_full_state.json'),r);put(Path('real_execution')/(kind+'_comparisons.json'),comp);put(Path('real_execution')/(kind+'_native_differences.json'),limits);real_comp.extend(comp);real_fails.extend(fail)
    for sid in ids[kind]:
     name=sid.split('::')[1];values=r['outputs'][-1][name];real.append({'source_id':sid,'native_security_id':pid,'seed_version':cfg['version'],'status':'ENDPOINT_CERTIFIED'if all(v['raw']is not None for v in values)else'ENDPOINT_UNCERTIFIED','raw':[v['raw']for v in values],'endpoint_certificates':values,'historical_status_counts':{k:v for k,v in cnts.items()if k.startswith(name+':')},'project_reference_failures':sum(f['source_id']==sid for f in fail),'native_math_differences':sum(f['source_id']==sid for f in limits),'input_sha256':c['input']['sha256'],'score_at':c['score_at'],'max_dependency_assumed_available':max(rr['assumed_available_at']for rr in w),'actual_published_available':None,'profile':c['profile_version']})
    say({'stage':'REAL_TRAJECTORY_COMPLETE','id':pid,'kind':kind,'status_counts':cnts,'reference_failures':len(fail),'native_differences':len(limits)})
 put(Path('real_results.json'),real);put(Path('real_project_reference_failures.json'),real_fails)
 for b in pub['files']+c['input_pins']:assert sha(b['path'])==b['sha256']
 usage=resource.getrusage(resource.RUSAGE_SELF);assert usage.ru_maxrss<1024**3;result={'actual_exit':0,'PID':os.getpid(),'artificial_shared_trajectories':len(art),'artificial_project_reference_failures':sum(x['project_reference_failures']for x in art),'artificial_native_math_differences':sum(x['native_math_differences']for x in art),'real_configurations':len(real),'real_status_counts':dict(collections.Counter(x['status']for x in real)),'real_historical_scalars':len(real_comp),'real_project_reference_failures':len(real_fails),'source_table_and_v16_reads':0,'old_accepted_packet_decodes':1,'packet_bytes':len(raw),'RSS_Darwin_bytes':usage.ru_maxrss,'elapsed_seconds':time.monotonic()-t0,'formal_count_increment':0,'controller_signoff':None};put(Path('run_result.json'),result);say({'stage':'COMPLETE',**result});log.close()
if __name__=='__main__':main()
