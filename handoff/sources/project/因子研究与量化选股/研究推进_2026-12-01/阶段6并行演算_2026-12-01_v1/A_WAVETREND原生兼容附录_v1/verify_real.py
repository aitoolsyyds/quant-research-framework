"""Reuse frozen source-native outputs and compare independent source-state recurrence."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
import importlib.util,json,hashlib,time,resource,os,struct
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent
load=lambda p:json.loads(Path(p).read_text())
def sha(p):return hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def module(name,path):
    spec=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);return m
def main():
    if (H/'started.json').exists():raise RuntimeError('NO_BLIND_REPLAY')
    cfg=load(H/'contract.json');begin=time.monotonic();log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    for n,pin in cfg['bindings'].items():assert Path(pin['path']).stat().st_size==pin['bytes'] and sha(pin['path'])==pin['sha256'],n
    for n,pin in load(H/'READY.json')['files'].items():assert sha(H/n)==pin['sha256'],n
    put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'verify_real.py')]})
    A=Path(cfg['bindings']['old_contract']['path']).parent;root=H.parents[2]
    # Only the registered WAVETREND roles, actual Stage5 guard, before quote decode.
    entry=root/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(entry))
    reader=module('wave_scoped_s5',entry/'reader.py').Stage5Reader();ident=reader.guard_identity()
    ap={'path':str(root/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json'),'sha256':'ea8374f88fc918db0b8a2ed8e484c10b118e783f01d66fbfd597cbe9a273ce84'}
    consumer=module('wave_parent_consumer',A/'consumer.py');consumer.check_request(cfg['source_id'],cfg['source_field_roles'],definition_version=cfg['source_version'],score_at=cfg['score_at'])
    from dataclasses import asdict
    guards=[]
    for role,field in cfg['source_field_roles'].items():
        v=reader.read_for_use(cfg['source_id'],role,purpose='stage6_numeric_validation',**ident,binding={'fields':[field]},stage5_approval=ap)
        assert v.allowed;guards.append(asdict(v))
    put('runtime_guards.json',{'before_packet_decode':True,'actual':guards})
    packet=Path(cfg['packet']['path']);stat=packet.stat();payload=packet.read_bytes()
    assert len(payload)==cfg['packet']['bytes'] and hashlib.sha256(payload).hexdigest()==cfg['packet']['sha256']
    pa.set_cpu_count(2);cols=['native_security_id','session_date','high','low','close','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
    tab=pq.read_table(pa.BufferReader(payload),columns=cols);rows=tab.to_pylist();assert len(rows)==17367 and tab.nbytes<16*1024**2
    say({'stage':'EXISTING_CACHE_PROJECTION','rows':len(rows),'pid':os.getpid(),'original_source_body_reads':0})
    archived=[r for r in load(A/'raw_results.json') if r['source_id']==cfg['source_id']]
    history=pq.read_table(A/'real_history.parquet',filters=[('source_id','=',cfg['source_id'])]).to_pylist()
    emulator=module('independent_B_wave',cfg['bindings']['B_review']['path'])
    out=[];scalars=0;numeric=0
    for record in archived:
        w=sorted([r for r in rows if r['native_security_id']==record['native_security_id'] and str(r['session_date'])[:10]>=record['input_start']],key=lambda r:r['session_date'])
        state=consumer.status(cfg['function'],w);assert state==record['value_status']
        hist=[r for r in history if r['native_security_id']==record['native_security_id'] and r['execution_version']==record['execution_version']]
        new={**record,'prior_execution_version':record['execution_version'],'execution_version':cfg['version'],'state_seed_configuration':record['execution_version'],'source_conformance':None,'project_version':None,'project_raw':None}
        if state=='VALID':
            reference,trace=emulator.source_float({k:[r[k] for r in w] for k in ['high','low','close']})
            assert len(reference)==len(hist)==len(w)-41
            vectors=[]
            for i,(actual,old) in enumerate(zip(reference,hist),41):
                assert old['input_ordinal']==i
                saved=list(map(float,old['native']))
                assert all(struct.pack('>d',x)==struct.pack('>d',y) for x,y in zip(actual,saved)),(i,actual,saved)
                vectors.append({'input_ordinal':i,'date':w[i]['session_date'],'archived_native':old['native'],'independent_source_binary64':list(map(repr,actual)),'binary64_bytes_exact':True,'original_ideal80':old['reference80'],'original_ideal80_pass':old['native_math_pass']})
            assert reference[-1]==record['native_raw'];scalars+=2*len(hist);numeric+=1
            new['source_conformance']={'vectors':len(hist),'scalars':2*len(hist),'exact_binary64_all':True}
            put('real_source_compatibility_vectors.json',vectors)
            put('real_dependency_rows.json',{'packet':cfg['packet'],'native_security_id':record['native_security_id'],'rows':w,'source_state_trace':trace,'source_profile':cfg['version']})
        else:assert hist==[] and record['native_raw'] is None
        out.append(new);say({'stage':'CONFIGURATION','id':record['native_security_id'],'seed':record['execution_version'],'status':state,'matched':new['source_conformance']})
    assert numeric==1 and len(out)==6
    assert (packet.stat().st_size,packet.stat().st_mtime_ns)==(stat.st_size,stat.st_mtime_ns)
    for n,pin in cfg['bindings'].items():assert sha(pin['path'])==pin['sha256'],n
    put('real_results.json',out)
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    result={'status':'SOURCE_COMPATIBILITY_FIXED_CASE_READY_FOR_CONTROLLER','pid':os.getpid(),'actual_exit':0,'cases':6,'valid':numeric,'missing_prefix':5,'history_scalars_exact':scalars,'history_vectors_exact':scalars//2,'elapsed_seconds':time.monotonic()-begin,'RSS_Darwin_bytes':u.ru_maxrss,'cache_read_bytes':len(payload),'cache_decode_count':1,'original_source_reads':0,'new_C_calls':0,'adopted_mathematical_project':False,'ideal_math_disagreements_retained':True,'controller_signoff':None}
    put('run_result.json',result);say(result);log.close()
if __name__=='__main__':main()
