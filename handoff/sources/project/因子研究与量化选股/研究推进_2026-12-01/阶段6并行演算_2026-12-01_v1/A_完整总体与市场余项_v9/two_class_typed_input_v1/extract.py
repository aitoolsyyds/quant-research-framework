"""Use accepted G2+emptyRG adapter, metered scoped projection only; no factors."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
from collections import Counter
import io,json,hashlib,types,importlib.util,os,time,resource,csv
import psutil
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parent;R=H.parents[3];S=R/'研究推进_2026-12-01/阶段5顺序数据验收';M=R/'中控/新中控接手_2026-12-01'
REQ=P/'MomRev_two_new_classes_exact_read_request_v1.json';AUTH=M/'MomRev两新增类股有界输入提取中控批准_v1.json';CODE=S/'G2_既有行情注册适配_v1/legacy_stocks.py';DESC=S/'G2_既有行情注册适配_v1/source_descriptor.json'
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def pin(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def mod(n,p):s=importlib.util.spec_from_file_location(n,p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

class Meter:
    def __init__(self,c):self.c=c;self.bytes=0;self.rows=0;self.scans=[];self.reads=[];self.peak=0
    def reserve(self,n):
        if self.bytes+n>self.c['observed_filebytes_max']:raise RuntimeError('BYTE_BUDGET_BEFORE_READ')
    def charge(self,n,path,offset,kind):self.bytes+=n;self.reads.append({'path':path,'offset':offset,'bytes':n,'kind':kind})
    def charge_rows(self,n):
        self.rows+=n;self.peak=max(self.peak,psutil.Process().memory_info().rss)
        if self.rows>self.c['physical_rows_max']or self.peak>self.c['RSS_max']:raise RuntimeError('ROW_OR_RSS_CAP')

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_SOURCE_REPLAY'
    for name,b in json.loads((H/'READY.json').read_text())['files'].items():assert sha(b['path'])==b['sha256'],name
    a=json.loads(AUTH.read_text());request=json.loads(REQ.read_text());assert a['status']=='APPROVED_BOUNDED_TWO_CLASS_INPUT_EXTRACTION_ONLY'and a['request']['sha256']==sha(REQ)
    assert a['constraints']['ids']==[119352,192918]and request['native_ids']==a['constraints']['ids'];c=a['constraints'];ids=c['ids'];score='2021-01-04T21:00:00+00:00';descriptor=json.loads(DESC.read_text());start=time.monotonic();log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'extract.py')],'authorization':pin(AUTH),'request':pin(REQ)})
    # Actual source-purpose guard before constructor identity decoding or typed body reads.
    base=json.loads((P.parent/'A_市场66与月窗组件_v8/High52_contract.json').read_text());entry=S/'A_阶段5统一入口收尾_v1';sys.path.insert(0,str(entry));rd=mod('newclassSourceUse',entry/'reader.py').Stage5Reader();assert rd.guard_identity()==base['stage5_identity'];g=rd.read_for_use('OSAP:2026.10:MomRev','ret',purpose='stage6_numeric_validation',**base['stage5_identity'],stage5_approval=base['stage5_approval'],binding={'fields':['stocks.closeadj','stocks.date']});assert g.allowed;put('runtime_guard.json',{'before_body':True,'actual':asdict(g),'purpose_mask':800})
    parts={str(Path(x['path']).resolve()):x for x in descriptor['parts']if x['kind']=='typed'and x['bucket']in {i%64 for i in ids}}
    groups={Path(x['path']).name:x['selected_groups']for x in request['source_parts']};groups['quarantine.parquet']=[]
    identity={str(Path(descriptor[k]).resolve())for k in ['overlay_identity','preunit_candidates']};allowed=set(parts)|identity
    refs={str(Path(descriptor['bindings'][k]['path']).resolve())for k in ['B_store_manifest','B_bottom_reader','B_overlay_manifest','B_overlay','B_preunit','B_mapping','G2_coverage_receipt','G2_coverage_manifest']}
    before={p:(Path(p).stat().st_size,Path(p).stat().st_mtime_ns)for p in parts};meter=Meter(c);pa.set_cpu_count(2);pa.set_io_thread_count(2)
    BasePath=type(Path())
    class BudgetPath(BasePath):
        def read_bytes(self):
            name=str(self.resolve())
            if name not in refs:raise RuntimeError('UNEXPECTED_G2_BINDING_READ')
            meter.reserve(self.stat().st_size);data=super().read_bytes();meter.charge(len(data),name,0,'G2_binding_hash_bytes');return data
    class Counted(io.RawIOBase):
        def __init__(self,path):super().__init__();self.path=str(Path(path).resolve());self.f=open(path,'rb',buffering=0);self.size=os.fstat(self.f.fileno()).st_size
        def readable(self):return True
        def seekable(self):return True
        def seek(self,*a):return self.f.seek(*a)
        def tell(self):return self.f.tell()
        def read(self,n=-1):
            pos=self.f.tell();want=max(0,self.size-pos)if n is None or n<0 else min(n,max(0,self.size-pos));meter.reserve(want);data=self.f.read(n);meter.charge(len(data),self.path,pos,'Arrow_read');return data
        def readinto(self,b):v=self.read(len(b));b[:len(v)]=v;return len(v)
        def close(self):
            if not self.closed:self.f.close()
            super().close()
    class Parquet:
        def __init__(self,path,*args,**kw):
            self.path=str(Path(path).resolve())
            if self.path not in allowed:raise RuntimeError('UNAUTHORIZED_PARQUET_BODY')
            self.file=Counted(path);kw.update(memory_map=False,pre_buffer=False);self.pf=pq.ParquetFile(self.file,*args,**kw)
        def __enter__(self):return self
        def __exit__(self,*args):self.close()
        def close(self):self.pf.close();self.file.close()
        def iter_batches(self,*args,**kw):
            selection=kw.get('row_groups');typed=self.path in parts
            if typed and (not isinstance(selection,list)or len(selection)!=1):raise RuntimeError('EXPLICIT_SINGLE_RG_REQUIRED')
            expected=self.pf.metadata.num_rows if selection is None else sum(self.pf.metadata.row_group(i).num_rows for i in selection)
            if meter.rows+expected>c['physical_rows_max']:raise RuntimeError('ROW_CAP_BEFORE_DECODE')
            event={'path':self.path,'row_groups':selection,'columns':kw.get('columns'),'rows':0,'kind':'typed'if typed else'identity'};meter.scans.append(event)
            try:
                for b in self.pf.iter_batches(*args,**kw):meter.charge_rows(len(b));event['rows']+=len(b);yield b
            finally:
                say({'stage':'PHYSICAL_RG_COMPLETE','path':Path(self.path).name,'row_groups':selection,'rows':event['rows'],'total_physical_rows':meter.rows,'read_bytes':meter.bytes,'peak_RSS':meter.peak})
                if not typed:self.close()
    gm=mod('approvedG2newclass',CODE);gm.Path=BudgetPath;gm.pq=types.SimpleNamespace(ParquetFile=Parquet);fix=mod('approvedEmptyRGrepair',request['empty_RG_adapter']['path']);adapter=fix.repaired_adapter(gm.LegacyStocks)(str(DESC))
    fields=['date','ticker','closeadj','native_security_id','security_id','native_key_state','candidate_native_security_id','ordinary_observation_ready','quarantine_reason','field_issue_mask','parquet_physical_ordinal','source_row_group','source_row_offset','source_snapshot_id','source_file_id','assumed_available_at','published_at','available_at','availability_model_id','source_lastupdated_date']
    rows=[]
    for b in adapter.iter_batches(fields=fields,start=request['history_start'],end=request['history_end'],native_keys=ids,availability_policy='assumed_model',model_id=descriptor['availability_model_id'],as_of=score,batch_size=8192,row_group_selection=groups):
        t=pa.Table.from_batches([b]);t=t.append_column('purpose_closeadj_quality_ready',adapter.purpose_field_quality(t,['closeadj']));rows.extend(t.to_pylist());assert len(rows)<=1600
    assert len({(r['native_security_id'],r['date'])for r in rows})==len(rows)and len({r['parquet_physical_ordinal']for r in rows})==len(rows)
    assert all(r['native_key_state']in ['EXACT_SNAPSHOT_JOIN','EXACT_RECONCILED_SNAPSHOT_CLASS']and r['published_at']is None and r['available_at']is None for r in rows)
    observed=pa.Table.from_pylist(rows);pq.write_table(observed,H/'observed_closeadj_REAL.parquet',compression='zstd')
    cal=list(csv.DictReader(Path(request['calendar']['path']).open()));cal=[r for r in cal if request['history_start']<=r['session_date']<=request['history_end']];dates=[r['session_date']for r in cal];lookup={(r['native_security_id'],str(r['date'])):r for r in rows};grid=[];qc=[]
    for pid in ids:
        states=Counter()
        for day in dates:
            r=lookup.get((pid,day));state='MISSING_SOURCE_OBSERVATION'if r is None else'VALID_OBSERVATION';p=r['closeadj']if r else None
            if r is not None and not r['purpose_closeadj_quality_ready']:state='PURPOSE_800_REJECT'
            if r is not None and(p is None or not __import__('math').isfinite(p)or p<=0):state='INVALID_OR_UNKNOWN_PRICE_INDEX'
            if r is not None and(r['assumed_available_at']is None or r['assumed_available_at']>datetime.fromisoformat(score)):state='ASSUMED_TIME_UNAVAILABLE'
            states[state]+=1
            grid.append({'native_security_id':pid,'session_date':datetime.fromisoformat(day).date(),'closeadj':p,'source_observation_present':r is not None,'input_status':state,'field_issue_mask':r['field_issue_mask']if r else None,'parquet_physical_ordinal':r['parquet_physical_ordinal']if r else None,'source_row_group':r['source_row_group']if r else None,'source_row_offset':r['source_row_offset']if r else None,'assumed_available_at':r['assumed_available_at']if r else None,'published_at':None,'available_at':None,'source_file_id':r['source_file_id']if r else None,'source_snapshot_id':r['source_snapshot_id']if r else None})
        qc.append({'native_security_id':pid,'expected_grid_slots':len(dates),'states':dict(states),'absence_cause':'Only source absence observed; not IPO inference'})
    assert len(grid)<=c['output_grid_max'];output=pa.Table.from_pylist(grid);assert output.nbytes<c['output_bytes_max'];pq.write_table(output,H/'two_class_month_window_grid_REAL.parquet',compression='zstd')
    typed=[(r['path'],g)for r in meter.scans if r['kind']=='typed'for g in r['row_groups']];assert len(typed)==len(set(typed))==22
    assert not any('quarantine.parquet'in r['path']for r in meter.reads);assert all((Path(p).stat().st_size,Path(p).stat().st_mtime_ns)==v for p,v in before.items())
    result={'status':'TWO_CLASS_REAL_INPUT_PENDING_CONTROLLER_ACCEPTANCE','actual_exit':0,'pid':os.getpid(),'observed_rows':len(rows),'grid_rows':len(grid),'quality_counts':qc,'output':pin(H/'two_class_month_window_grid_REAL.parquet'),'observed_output':pin(H/'observed_closeadj_REAL.parquet'),'source_typed_RG_calls':22,'each_RG_once':True,'quarantine_source_body_reads':0,'original_raw_ZIP_string_body_reads':0,'physical_decoded_rows':meter.rows,'actual_source_and_G2_binding_file_read_bytes':meter.bytes,'observed_peak_RSS':meter.peak,'ru_maxrss_Darwin_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'elapsed_seconds':time.monotonic()-start,'constructor_identity_rows':1289,'before_after_typed_stats_unchanged':True,'assumed_model':descriptor['availability_model_id'],'published_available_actual':None,'factor_calculations':0,'controller_signoff':None};put('input_manifest.json',result);put('IO_trace.json',{'scans':meter.scans,'reads':meter.reads,'emptyRG_skips':adapter.empty_group_skips});say(result);log.close()
if __name__=='__main__':main()
