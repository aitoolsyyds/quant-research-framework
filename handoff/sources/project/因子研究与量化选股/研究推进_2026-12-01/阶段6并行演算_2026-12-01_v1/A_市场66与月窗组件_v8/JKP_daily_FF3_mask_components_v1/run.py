import sys
sys.dont_write_bytecode=True
from pathlib import Path
from datetime import datetime,timezone
from dataclasses import asdict
from collections import Counter
from decimal import Decimal as D
from fractions import Fraction as F
import json,hashlib,importlib.util,csv,math,time,resource,os
import pyarrow as pa
import pyarrow.parquet as pq
from daily_stats import calculate,independent
H=Path(__file__).resolve().parent;C=json.loads((H/'contract.json').read_text());sha=lambda p:hashlib.sha256(Path(p).read_bytes()).hexdigest()
def put(n,v):(H/n).write_text(json.dumps(v,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def module(name,path):s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);return m

def request(sid,version,price_basis,RFroute,family,clock,purpose='stage6_numeric_validation'):
    if sid not in C['source_scope']:raise ValueError('SOURCE_SCOPE_REJECT')
    if version!=C['version']:raise ValueError('PROJECT_VERSION_REJECT')
    if price_basis!='same_snapshot_splitclose_volume_and_closeadj_index':raise ValueError('PRICE_VOLUME_BASIS_REJECT')
    if RFroute!=C['RF_route']:raise ValueError('RF_FREQUENCY_ROUTE_REJECT')
    if family!='FF3':raise ValueError('FACTOR_FAMILY_REJECT')
    if clock!=C['score_at']:raise ValueError('CLOCK_REJECT')
    if purpose!='stage6_numeric_validation':raise ValueError('PURPOSE_REJECT')

def stage5():
    R=H.parents[3];e=R/'研究推进_2026-12-01/阶段5顺序数据验收/A_阶段5统一入口收尾_v1';sys.path.insert(0,str(e));rd=module('jkp4stage5',e/'reader.py').Stage5Reader();assert rd.guard_identity()==C['stage5_identity'];out=[]
    uses=[('JKP153:rmax1_21d','raw_ret',['stocks.closeadj','stocks.date']),('JKP153:rmax5_21d','raw_ret',['stocks.closeadj','stocks.date']),('JKP153:rmax5_rvol_21d','rmax5_21d',['stocks.closeadj','stocks.date']),('JKP153:rmax5_rvol_21d','rvol_252d',['stocks.closeadj','stocks.date']),('JKP153:ami_126d','raw_ret',['stocks.closeadj','stocks.date']),('JKP153:ami_126d','price',['stocks.close']),('JKP153:ami_126d','volume',['stocks.volume'])]
    for sid,role,fields in uses:
        d=rd.read_for_use(sid,role,purpose='stage6_numeric_validation',**C['stage5_identity'],binding={'fields':fields},stage5_approval=C['stage5_approval']);assert d.allowed,(sid,role,d.code);out.append(asdict(d))
    # This specific mismatch cannot be solved by a global price-field fallback.
    blocked=rd.check_use('JKP153:prc_highprc_252d','P_adj',purpose='stage6_numeric_validation',**C['stage5_identity'],binding={'fields':['stocks.close']},stage5_approval=C['stage5_approval']);assert not blocked.allowed
    return {'actual':out,'before_packet_decode':True,'pricehigh_role_delta_still_required':asdict(blocked)}

def main():
    assert not(H/'started.json').exists(),'NO_BLIND_REPLAY'
    for n,b in json.loads((H/'READY.json').read_text())['core_files'].items():assert sha(H/n)==b['sha256']
    for name,b in C['bindings'].items():assert Path(b['path']).stat().st_size==b['bytes']and sha(b['path'])==b['sha256'],name
    receipt=json.loads(Path(C['bindings']['FF3_mask_receipt']['path']).read_text());assert receipt['route']==C['mask_route']and receipt['purpose']==C['mask_purpose']
    start=time.monotonic();put('started.json',{'pid':os.getpid(),'at_utc':datetime.now(timezone.utc),'command':[sys.executable,str(H/'run.py')]});log=open(H/'run.log','x',buffering=1)
    def say(v):s=json.dumps(v,default=str);print(s,flush=True);log.write(s+'\n')
    for sid in C['source_scope']:request(sid,C['version'],'same_snapshot_splitclose_volume_and_closeadj_index',C['RF_route'],'FF3',C['score_at'])
    put('runtime_guards.json',stage5())
    # Exact accepted public wrapper + separate RF reader/time purpose, no fallback.
    wm=module('boundMarketDateMask',C['bindings']['FF3_mask_wrapper']['path']);wrapper=wm.FF3DateValidity();rfmod=module('boundRFreader',C['bindings']['RF_reader']['path']);rf=rfmod.RFReader(C['RF_route']);tg=module('boundRFtimeGate',C['bindings']['RF_time_gate']['path'])
    p=Path(C['packet']['path']);st=p.stat();payload=p.read_bytes();assert len(payload)==C['packet']['bytes']and hashlib.sha256(payload).hexdigest()==C['packet']['sha256'];pa.set_cpu_count(2)
    cols=['native_security_id','session_date','close','closeadj','volume','source_observation_present','field_issue_mask','assumed_available_at','published_at','available_at','parquet_physical_ordinal']
    tab=pq.read_table(pa.BufferReader(payload),columns=cols);rows=tab.to_pylist();assert len(rows)==17367 and tab.nbytes<16*1024**2
    windows={pid:sorted([r for r in rows if r['native_security_id']==pid and '2019-12-31'<=str(r['session_date'])[:10]<='2020-12-31'],key=lambda r:r['session_date'])for pid in C['IDs']}
    dates=sorted({str(r['session_date'])[:10]for w in windows.values()for r in w});assert dates[0]=='2019-12-31'and dates[-1]=='2020-12-31'
    mask=wrapper.lookup(dates,C['score_at'],purpose=C['mask_purpose'],route_id=C['mask_route'],source_family='FF3');assert [r['observation_date']for r in mask['rows']]==dates;maskmap={r['observation_date']:r['market_nonmissing']for r in mask['rows']};put('actual_FF3_date_mask.json',mask)
    # Provenance-preserving actual positive/negative calls; invalid requests not replaced.
    negatives=[]
    for name,kw in [('wrong_family',{'source_family':'FF5'}),('wrong_purpose',{'purpose':'live'}),('wrong_route',{'route_id':'FRENCH_DAILY_RF'}),('before_month_complete',{'score_at':'2020-12-31T21:00:00Z'}),('before_first_next_close',{'score_at':'2021-01-04T20:59:59Z'})]:
        args=dict(purpose=C['mask_purpose'],route_id=C['mask_route'],source_family='FF3');score=kw.pop('score_at',C['score_at']);args.update(kw)
        try:wrapper.lookup(['2020-12-31'],score,**args)
        except ValueError as e:negatives.append({'name':name,'rejected':True,'error':str(e)})
        else:raise AssertionError('negative mask accepted '+name)
    put('actual_mask_negative_calls.json',negatives)
    gate=tg.evaluate_time(dates,C['score_at'],purpose=C['RF_time_purpose'],route_id=C['RF_time_route']);assert gate['status']=='ALLOWED_LIMITED_RETROSPECTIVE_TIME_GATE_ONLY';put('actual_RF_time_gate.json',gate)
    rfrows={}
    for day in dates:
        r=rf.get(day,purpose='retrospective_covariate_qc');assert r['status']=='OK_COVARIATE_ONLY'and r['rf_decimal']is not None;r['same_original_month']=day[:7];rfrows[day]=r
    # Verify source monthly percent/100/21 directly; never swap to dailyRF file.
    rawRF={r['session_date']:r for r in csv.DictReader(Path(C['bindings']['RF_proxy_CSV']['path']).open())}
    for day,r in rfrows.items():
        rr=rawRF[day];assert rr['source_month']==day[:7].replace('-','');assert float(D(rr['monthly_source_percent'])/100/21)==r['rf_decimal'];r['source_month']=rr['source_month'];r['monthly_source_percent']=rr['monthly_source_percent']
    put('actual_RF_inputs.json',rfrows);say({'stage':'MASK_RF_BOUND','dates':len(dates),'mask_false':sum(not x for x in maskmap.values()),'RF_frequency':'same_month_monthly/100/21','sourcebody_paid':0})
    outputs=[];allbase=[];funnel=[];failures=[]
    def ready(row,field):
        q=row[field];t=row['assumed_available_at']
        return bool(row['source_observation_present']and q is not None and math.isfinite(q)and(q>=0 if field=='volume'else q>0)and row['field_issue_mask']is not None and not(int(row['field_issue_mask'])&C['field_masks'][field])and t is not None and t.tzinfo is not None and t<=datetime.fromisoformat(C['score_at'])and row['published_at']is None and row['available_at']is None)
    for pid,w in windows.items():
        observed=[];excluded=[]
        for prev,cur in zip(w,w[1:]):
            day=str(cur['session_date'])[:10]
            if not cur['source_observation_present']:excluded.append({'date':day,'reason':'GRID_NO_SOURCE_ROW'});continue
            if not maskmap[day]:excluded.append({'date':day,'reason':'FF3_MARKET_NONMISSING_FALSE'});continue
            if not ready(cur,'closeadj')or not ready(prev,'closeadj')or(cur['session_date']-prev['session_date']).days>14:
                excluded.append({'date':day,'reason':'UNKNOWN_OR_QUALITY_INVALID_CONSECUTIVE_RETURN'});continue
            ret=cur['closeadj']/prev['closeadj']-1;exact=F.from_float(cur['closeadj'])/F.from_float(prev['closeadj'])-1;qr=D(exact.numerator)/D(exact.denominator);assert abs(D.from_float(ret)-qr)<=D('1e-12')+D('1e-10')*abs(qr)
            dvol=cur['close']*cur['volume']if ready(cur,'close')and ready(cur,'volume')else None
            excess=ret-rfrows[day]['rf_decimal'];observed.append({'native_security_id':pid,'date':day,'ret':ret,'ret_exc':excess,'dolvol':dvol,'price_splitadj':cur['close'],'volume_splitadj':cur['volume'],'current_ordinal':cur['parquet_physical_ordinal'],'previous_ordinal':prev['parquet_physical_ordinal'],'RF_original_month':rfrows[day]['source_month'],'RF_source_line':rfrows[day]['source_line'],'FF3_source_line':next(r['source_line']for r in mask['rows']if r['observation_date']==day)})
        zeros=Counter(r['date'][:7]for r in observed if r['ret']==0)
        base=[r for r in observed if zeros[r['date'][:7]]<10]
        excluded.extend({'date':r['date'],'reason':'PROJECT_ZERO_OBS_MONTH_GE10'}for r in observed if zeros[r['date'][:7]]>=10)
        a=calculate(base);q=independent(base)
        for name in ['rmax1_21d','rmax5_21d','rmax5_rvol_21d','ami_126d']:
            raw=a[name];answer=q[name];ok=None
            if raw is None:assert answer is None
            else:
                assert answer is not None;ok=abs(D.from_float(raw)-answer)<=D('1e-12')+D('1e-10')*abs(answer)
                if not ok:failures.append({'id':pid,'name':name,'raw':raw,'oracle100':str(answer)})
            outputs.append({'source_id':'JKP153:'+name,'source_version':C['source_version'],'input_project_version':C['version'],'native_security_id':pid,'status':'VALID'if raw is not None else'INSUFFICIENT_OR_SOURCE_CONSTANT_GUARD','raw':raw,'independent_fraction_Decimal100':str(answer)if answer is not None else None,'comparison_pass':ok,'counts':a['counts'],'rvol_252d_component':a['rvol_252d']if name=='rmax5_rvol_21d'else None,'score_at':C['score_at'],'actual_published_available':None,'market_mask_route':C['mask_route'],'RF_route':C['RF_route'],'original_author_market_RF_flag_and_wealth_equivalent':False,'direction':None,'score':None,'future_label':None})
        allbase.append({'native_security_id':pid,'price_dependencies':w,'pre_zero_screen':observed,'selected_base':base,'zero_count_by_month':dict(zeros),'excluded':excluded});funnel.append({'native_security_id':pid,'physical_grid_rows_in_window':len(w),'observed_return_rows':len(observed),'selected_after_local_zero_screen':len(base),'excluded_counts':dict(Counter(r['reason']for r in excluded)),'statistics_counts':a['counts']});say({'stage':'ID_COMPLETE','id':pid,'selected':len(base),'values':a})
    put('raw_results.json',outputs);put('selected_base_lineage.json',{'packet':C['packet'],'columns':cols,'ALL_public_dependency_dates':dates,'securities':allbase});put('funnel.json',funnel);put('comparison_failures.json',failures)
    assert(p.stat().st_size,p.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
    u=resource.getrusage(resource.RUSAGE_SELF);assert u.ru_maxrss<1024**3
    result={'status':'FOUR_NAMED_PROJECT_DAILY_COMPONENTS_PENDING_CONTROLLER','actual_exit':0,'pid':os.getpid(),'source_IDs':4,'cases':len(outputs),'counts':dict(Counter(r['status']for r in outputs)),'math_failed_components':len(failures),'cache_decode_count':1,'cache_read_bytes':len(payload),'Arrow_bytes':tab.nbytes,'RSS_Darwin_bytes':u.ru_maxrss,'elapsed_seconds':time.monotonic()-start,'public_FF_source_read_via_accepted_wrapper':True,'original_paid_source_body_reads':0,'prc_high_wrong_role_not_executed':True,'future_labels':0,'effects':0,'controller_signoff':None};put('run_result.json',result);say(result);log.close()
if __name__=='__main__':main()
