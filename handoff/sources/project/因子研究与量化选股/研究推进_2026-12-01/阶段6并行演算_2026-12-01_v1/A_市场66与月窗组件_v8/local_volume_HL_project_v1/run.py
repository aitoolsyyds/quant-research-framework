import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from collections import defaultdict,Counter
from decimal import Decimal as D
from fractions import Fraction
import json,hashlib,time,resource,os,math
import pyarrow as pa
import pyarrow.parquet as pq
from consumer import C,stage5,request,check_row,UNITS
from components import volume_trend,cs_hl
from oracles import volume_answer,cs_answer
H=Path(__file__).resolve().parent
sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def equal(a,b):
    if a is None or b is None:return a is b
    q=D(b.numerator)/D(b.denominator) if isinstance(b,Fraction) else D(b)
    return abs(D.from_float(float(a))-q)<=D('1e-12')+D('1e-10')*abs(q)
def main():
    assert not (H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,v in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==v['sha256'],n
    for v in C['source_bindings']:assert sha(v['path'])==v['sha256']
    start=time.monotonic();log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]})
    for name,meta in C['projects'].items():request(meta['name'],['volume'] if name=='VolumeTrend' else ['high','low','close','volume'],UNITS,C['score_at'])
    guards=stage5();put('runtime_guards.json',{'before_decode':True,'checks':guards,'extra_CS_volume_role':'Explicit new local project, base volume contract checked via registered VolumeTrend vol use. Not original CS role added to registry.'})
    packet=Path(C['packet']['path']);s=packet.stat();data=packet.read_bytes();assert len(data)==C['packet']['bytes'] and hashlib.sha256(data).hexdigest()==C['packet']['sha256']
    pa.set_cpu_count(2);cols=['native_security_id','session_date','high','low','close','volume','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
    tab=pq.read_table(pa.BufferReader(data),columns=cols);rows=tab.to_pylist();assert len(rows)==17367 and tab.nbytes<16*1024**2
    say({'stage':'CACHE_PROJECTION','rows':len(rows),'bytes':len(data),'pid':os.getpid(),'sourcebody':0})
    result=[];dependencies=[];details=[];failures=[];monthly=[]
    for pid in C['fixed_IDs']:
        grid=sorted([r for r in rows if r['native_security_id']==pid],key=lambda r:r['session_date']);obs=[r for r in grid if r['source_observation_present']]
        assert len(grid)==5789 and len({str(r['session_date']) for r in grid})==len(grid)
        bucket=defaultdict(list);gridcounts=Counter(str(r['session_date'])[:7] for r in grid)
        bad=[{'date':str(r['session_date']),'ordinal':r['parquet_physical_ordinal'],'reason':check_row(r,['volume'])} for r in obs if check_row(r,['volume'])!='VALID']
        for r in obs:bucket[str(r['session_date'])[:7]].append(r)
        sums=[]
        if not bad:
            for month,rr in sorted(bucket.items()):
                # Exact Fraction sum of supplied binary64 volumes; single final round to numeric input.
                exact=sum((Fraction.from_float(r['volume']) for r in rr),Fraction(0));value=float(exact);sums.append((month,value))
                monthly.append({'native_security_id':pid,'month':month,'volume':value,'exact_sum':str(exact),'observed_daily_rows':len(rr),'grid_session_rows':gridcounts[month],'all_grid_sessions_observed':len(rr)==gridcounts[month],'cache_first_month_partial':month=='1997-12','source_ordinals':[r['parquet_physical_ordinal'] for r in rr]})
            a=volume_trend(sums,'2020-12');b=volume_answer(sums,'2020-12');assert equal(a['raw'],b)
        else:a={'status':'INPUT_PURPOSE_HOLD','raw':None};b=None
        result.append({'source_id':'OSAP:2026.10:VolumeTrend','source_version':C['source_versions']['OSAP'],'project_version':C['projects']['VolumeTrend']['name'],'native_security_id':pid,'status':a['status'],'raw':a['raw'],'component_details':a,'Fraction_oracle':str(b) if b is not None else None,'bad_inputs':bad,'original_source_status':C['original_source_status']['VolumeTrend'],'score_at':C['score_at'],'published_at':None,'available_at':None,'directions':None,'scores':None,'future_labels':None})
        badhl=[{'date':str(r['session_date']),'ordinal':r['parquet_physical_ordinal'],'reason':check_row(r,['high','low','close','volume'])} for r in obs if check_row(r,['high','low','close','volume'])!='VALID']
        if not badhl:
            hlrows=[{'date':str(r['session_date'])[:10],**{f:r[f] for f in ['high','low','close','volume']}} for r in obs]
            h=cs_hl(hlrows,'2020-12');q=cs_answer(hlrows,'2020-12');assert h['spread_count']==q['count']
            # Verify every daily component, not just endpoint/month averages.
            for x,y in zip(h['daily'],q['daily']):
                assert x['date']==y['date']
                for f in ['spread','sigma']:
                    if not equal(x[f],y[f]):failures.append({'native_security_id':pid,'date':x['date'],'output':f,'producer':x[f],'oracle100':str(y[f])})
            for f in ['spread','sigma']:
                if not equal(h[f],q[f]):failures.append({'native_security_id':pid,'month':'2020-12','output':f,'producer':h[f],'oracle100':str(q[f])})
            details.append({'native_security_id':pid,'daily':h['daily'],'independent_decimal100':q['daily']})
        else:h={'status':'INPUT_PURPOSE_HOLD','spread':None,'sigma':None,'spread_count':None,'sigma_count':None};q={}
        for sid,f,short in [('JKP153:bidaskhl_21d','spread','bidaskhl_21d'),('JKP-EXT251:rvolhl_21d','sigma','rvolhl_21d')]:
            result.append({'source_id':sid,'source_version':C['source_versions']['JKP'],'project_version':C['projects']['CS_HL']['name'],'native_security_id':pid,'status':h['status'],'raw':h[f],'Decimal100_oracle':str(q.get(f)),'spread_count':h['spread_count'],'sigma_count':h['sigma_count'],'bad_inputs':badhl,'original_source_status':C['original_source_status'][short],'score_at':C['score_at'],'published_at':None,'available_at':None,'directions':None,'scores':None,'future_labels':None})
        dependencies.append({'native_security_id':pid,'grid_rows':len(grid),'observed_rows':len(obs),'rows':obs,'max_dependency_assumed_available':max((r['assumed_available_at'] for r in obs if r['assumed_available_at'] is not None),default=None),'no_source_rows_fabricated':True})
        say({'stage':'ID_COMPLETE','id':pid,'volume_status':a['status'],'volume_raw':a['raw'],'CS_status':h['status'],'spread':h['spread'],'sigma':h['sigma'],'CS_count':h['spread_count']})
    assert (packet.stat().st_size,packet.stat().st_mtime_ns)==(s.st_size,s.st_mtime_ns)
    put('raw_results.json',result);put('monthly_volume_inputs.json',monthly);put('CS_history_comparisons.json',details);put('dependency_rows.json',{'packet':C['packet'],'columns':cols,'securities':dependencies});put('comparison_failures.json',failures)
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    r={'status':'FIXED_CASE_PROJECT_COMPONENTS_PENDING_CONTROLLER' if not failures else 'LOCAL_MATH_DIFFERENCES_RETAINED','actual_exit':0,'pid':os.getpid(),'case_count':len(result),'counts':dict(Counter(r['status'] for r in result)),'math_failed_components':len(failures),'original_author_versions_accepted':0,'project_versions':2,'source_IDs':3,'cache_decode_count':1,'cache_read_bytes':len(data),'Arrow_bytes':tab.nbytes,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'original_source_body_reads':0,'effects':0,'controller_signoff':None}
    put('run_result.json',r);say(r);log.close()
if __name__=='__main__':main()
