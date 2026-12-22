"""Reuse one already accepted small quote packet, zero original typed/raw scans."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import date,datetime,timezone
from dataclasses import asdict
from collections import Counter
import json,hashlib,importlib.util,time,resource,os
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
H=Path(__file__).resolve().parent;C=json.loads((H/'selection_and_input_contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def pin(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,b in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==b['sha256']
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'command':[sys.executable,str(H/'read_input.py')],'at_utc':datetime.now(timezone.utc)});log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    qualification=json.loads((H/'qualification_actual.json').read_text())['rows'];assert len(qualification)==1 and qualification[0]['eligible']is True and qualification[0]['permaticker']==C['native_security_id']
    V=H.parent;R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));s=importlib.util.spec_from_file_location('long_input_s5',e/'reader.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m);rd=m.Stage5Reader();base=json.loads((V/'High52_contract.json').read_text());assert rd.guard_identity()==base['stage5_identity'];guards=[]
    for sid in C['missing_real_evidence_IDs']:
        role='monthly_total_return'if sid.startswith('JKP')else'ret'
        d=rd.read_for_use(sid,role,purpose='stage6_numeric_validation',**base['stage5_identity'],binding={'fields':['stocks.closeadj','stocks.date']},stage5_approval=base['stage5_approval']);assert d.allowed,(sid,role,d.code);guards.append(asdict(d))
    put('runtime_guards.json',{'actual':guards,'before_price_body_decode':True})
    b=C['existing_small_packet'];p=Path(b['path']);st=p.stat();payload=p.read_bytes();assert len(payload)==b['bytes']and hashlib.sha256(payload).hexdigest()==b['sha256'];pa.set_cpu_count(2)
    cols=C['requested_columns'];f=pq.ParquetFile(pa.BufferReader(payload));assert f.metadata.num_rows==94086 and f.metadata.num_row_groups==1
    table=f.read_row_group(0,columns=cols);table=table.append_column('small_cache_row_ordinal',pa.array(range(table.num_rows),pa.int64()))
    mask=pc.and_(pc.equal(table['permaticker'],C['native_security_id']),pc.and_(pc.greater_equal(table['date'],date(1997,12,31)),pc.less_equal(table['date'],date(2020,12,31))))
    selected=table.filter(mask);records=sorted(selected.to_pylist(),key=lambda r:r['date']);assert 0<len(records)<=6100 and len({r['date']for r in records})==len(records)
    assert all(r['security_id']=='SHARADAR:'+str(C['native_security_id'])for r in records)
    assert all(r['snapshot_id']=='sharadar-full-history-2026-12-01-fixed-snapshot'for r in records)
    score=datetime.fromisoformat(C['score_at']);assert all(r['available_at']is not None and r['available_at'].tzinfo is not None and r['available_at']<=score for r in records)
    converted=[{'native_security_id':r['permaticker'],'session_date':r['date'],'closeadj':r['closeadj'],'field_issue_mask':r['field_issue_mask'],'assumed_available_at':r['available_at'],'published_at':None,'available_at':None,'source_observation_present':True,'parquet_physical_ordinal':r['source_row_id'],'accepted_small_cache_row_ordinal':r['small_cache_row_ordinal'],'security_id':r['security_id'],'snapshot_id':r['snapshot_id']}for r in records]
    schema=pa.schema([('native_security_id',pa.int64()),('session_date',pa.date32()),('closeadj',pa.float64()),('field_issue_mask',pa.uint16()),('assumed_available_at',pa.timestamp('ns','UTC')),('published_at',pa.timestamp('ns','UTC')),('available_at',pa.timestamp('ns','UTC')),('source_observation_present',pa.bool_()),('parquet_physical_ordinal',pa.int64()),('accepted_small_cache_row_ordinal',pa.int64()),('security_id',pa.string()),('snapshot_id',pa.string())]);out=pa.Table.from_pylist(converted,schema=schema)
    pq.write_table(out,H/'long_closeadj_observed_REAL.parquet',compression='zstd')
    assert (p.stat().st_size,p.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
    bad=[{'date':str(r['date']),'mask':r['field_issue_mask'],'ordinal':r['source_row_id']}for r in records if r['closeadj']is None or int(r['field_issue_mask'])&800]
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3 and (H/'long_closeadj_observed_REAL.parquet').stat().st_size<16*1024**2
    r={'status':'LONG_PRICE_INPUT_READY_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'source_native_ID':C['native_security_id'],'old_small_packet':b,'source_snapshot':C['selected'],'physical_small_cache_RG_reads':[0],'physical_rows_decoded':table.num_rows,'logical_rows':out.num_rows,'source_original_body_reads':0,'rows_nonpurpose_clean':len(bad),'quality_exceptions_retained':bad,'min_date':records[0]['date'],'max_date':records[-1]['date'],'published_available_actual':None,'max_dependency_assumed_available':max(r['available_at']for r in records),'cache_payload_read_bytes':len(payload),'Arrow_projection_bytes':table.nbytes,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'output':pin(H/'long_closeadj_observed_REAL.parquet'),'columns':cols,'cache_mtime_before_after_unchanged':True,'controller_signoff':None}
    put('input_manifest.json',r);say(r);log.close()
if __name__=='__main__':main()
