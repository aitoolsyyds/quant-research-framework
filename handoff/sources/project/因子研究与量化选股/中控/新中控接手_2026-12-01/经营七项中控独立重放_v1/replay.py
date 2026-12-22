"""Independent V20 operating seven only. One shared accepted108 cache+quality projection after guard."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
import bisect,calendar,collections,csv,dataclasses,datetime as dt,gzip,hashlib,importlib.util,json,sys,resource
import pyarrow as pa
import pyarrow.parquet as pq
class Issue(Exception):pass
OUT=Path(__file__).resolve().parent;H=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_V20经营七项独立复核_v1');D=H.parent/'D_经营七项角色修正实现_v20';B=H.parents[2];P=B/'研究推进_2026-12-01';STAGE=P/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def mo(day):return day.year*12+day.month-1

def main():
    if not(D/'READY.json').exists()or not(D/'manifest.json').exists():raise RuntimeError('WAIT_D_FROZEN_READY_NO_CACHE_READ')
    assert not(OUT/'decode_started.json').exists(),'NO_CACHE_REPLAY'
    c=read(D/'batch_contract.json');ready=read(D/'READY.json');assert bind(Path(ready['manifest']['path']))==ready['manifest']
    for pin in read(D/'manifest.json')['files']:assert bind(Path(pin['path']))==pin
    # Actual approved guard before cache/quality decode.
    sys.path.insert(0,str(STAGE));sp=importlib.util.spec_from_file_location('C_V15_real_guard',STAGE/'reader.py');module=importlib.util.module_from_spec(sp);sp.loader.exec_module(module);reader=module.Stage5Reader();identity=reader.guard_identity();assert identity==read(D/'actual_guard_first_evidence.json')['identity']
    approval=B/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';guard=[]
    # Use D nonmathematical signed-role adapter only; no D numerical module.
    ss=importlib.util.spec_from_file_location('C_v20_signed_guard',D/'signed_role_delta.py');sm=importlib.util.module_from_spec(ss);ss.loader.exec_module(sm)
    signed=sm.SignedRoleDelta(c,reader,{'path':str(approval),'sha256':bind(approval)['sha256']})
    actual=signed.preflight();guard=actual['decisions']
    save('guard_before_decode.json',dict(status='PASS_REAL_SIGNED7_EFFECTIVE_ROLES',identity=identity,decisions=guard,before_cache_hash_or_decode=True,at_utc=dt.datetime.now(dt.timezone.utc).isoformat()))
    cal=B/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz';master=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv';notices=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/financial_nonreliance_notices.csv'
    cache=Path(c['input_cache']['path']);qualityfile=Path(c['quality_cache']['path']);refpath=Path(c['source_refs']['path'])
    paths=[p for p in D.iterdir()if p.is_file()]+[cache,qualityfile,refpath,cal,master,notices,Path(c['public_source']['path'])];paths=list(dict.fromkeys(paths));before=[bind(p)for p in paths]
    for key in ['input_cache','quality_cache','source_refs','public_source','quality_acceptance']:assert bind(Path(c[key]['path']))['sha256']==c[key]['sha256']
    with gzip.open(cal,'rt')as f:calendarrows=list(csv.DictReader(f))
    days=[dt.date.fromisoformat(r['session_date'])for r in calendarrows];closes=[dt.datetime.fromisoformat(r['close'])for r in calendarrows]
    def nxt(day):return closes[bisect.bisect_right(days,day)]
    def model(mm):
        y,m=divmod(mm+4,12);return nxt(dt.date(y,m+1,calendar.monthrange(y,m+1)[1]))
    clock=dt.datetime.fromisoformat(c['decision_at']);target=2020*12+11
    with master.open()as f:masters={r['security_id']:r for r in csv.DictReader(f)}
    with notices.open()as f:notice_rows=list(csv.DictReader(f))
    refs={r['parquet_physical_ordinal']:r for r in read(refpath)};fields=['assets','cor','ebitda','intexp','opex','rnd'];controls=['ticker','dimension','date','reportperiod','fiscalperiod']
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    save('decode_started.json',dict(at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),source_reads=0,facts_cache_reads=1,quality_cache_reads=1))
    data=pq.read_table(cache,columns=controls+['lastupdated','parquet_physical_ordinal']+fields).to_pylist()
    qfields=controls+['domain__'+k for k in controls]+fields+['domain__'+k for k in fields]
    qq=pq.read_table(qualityfile,columns=['parquet_physical_ordinal']+qfields).to_pylist();quality={r['parquet_physical_ordinal']:r for r in qq};assert len(data)==len(qq)==108
    save('decoded_projection.json',dict(data=data,quality=qq))
    prepared={}
    for pid in c['fixed_native_ids']:
        sec='SHARADAR:'+str(pid);meta=masters[sec];branches={}
        for dim in ['ARY','ARQ']:
            src=[r for r in data if r['ticker']==meta['ticker']and r['dimension']==dim];catalog={mo(r['reportperiod']):r['reportperiod']for r in src};records={};fiscal={}
            for mm,end in catalog.items():
                original=[r for r in src if r['reportperiod']==end];label=original[0]['fiscalperiod'];fiscal[mm]=label
                available=[r for r in original if r['date']>=end and nxt(r['date'])<=clock];selected=max(available,key=lambda r:r['date'])if available else None;cells={}
                for field in fields:
                    if selected is None:cells[field]=dict(value=None,state='CACHE_NATIVE_FACT_NOT_AVAILABLE',refs=[]);continue
                    row=selected;oid=row['parquet_physical_ordinal'];q=quality[oid];reference=refs[oid];assert reference['security_id']==sec and reference['currency_snapshot']==meta['currency'];assert all(q[k]==0 and q['domain__'+k]==0 for k in controls)
                    value=row[field];state='VALID'
                    if q[field]>=4 or q['domain__'+field]:state='REJECTED_FIELD_QUALITY_OR_DOMAIN'
                    elif value is None:state='SOURCE_MISSING'
                    assert value is None or isinstance(value,Decimal)
                    for notice in notice_rows:
                        if notice['permaticker']==str(pid)and nxt(dt.date.fromisoformat(notice['filing_date']))<=clock and row['date']<dt.date.fromisoformat(notice['filing_date']):state='REJECTED_KNOWN_NONRELIANCE'
                    cells[field]=dict(value=F(value)if state=='VALID'else None,state=state,refs=[dict(ordinal=oid,field=field,dimension=dim,reportperiod=str(end),filing_date=str(row['date']),assumed_at=nxt(row['date']).isoformat(),enum=q[field],domain=q['domain__'+field])])
                records[mm]=cells
            annualized={mm:dict(v)for mm,v in records.items()}
            if dim=='ARQ':
                indices={mm:(4*int(label[:4])+int(label[-1]),((mm%12+1)+3*(4-int(label[-1]))-1)%12+1)for mm,label in fiscal.items()}
                for mm in records:
                    window=sorted(m for m in records if m<=mm)[-4:];index,fy=indices[mm];continuous=len(window)==4 and [indices[m][0]for m in window]==list(range(index-3,index+1))and all(indices[m][1]==fy for m in window)
                    for field in ['cor','ebitda','intexp','opex','rnd']:
                        pieces=[records[m][field]for m in window];state='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT'if not continuous else next((v['state']for v in pieces if v['state']not in ['VALID','SOURCE_MISSING']), 'HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND'if any(v['state']=='SOURCE_MISSING'for v in pieces)and fiscal[mm].endswith('4')else'SOURCE_MISSING'if any(v['state']=='SOURCE_MISSING'for v in pieces)else'VALID')
                        annualized[mm][field]=dict(state=state,value=sum((p['value']for p in pieces),F(0))if state=='VALID'else None,refs=[r for p in pieces for r in p['refs']])
            branches[dim]=dict(raw=records,annualized=annualized,catalog=catalog)
        prepared[sec]=branches
    answers=[];branchanswers=[];flow_checks=[]
    for source in c['sources']:
        name=source['name']
        for pid in c['fixed_native_ids']:
            sec='SHARADAR:'+str(pid);branches={};allt=[]
            for dim in ['ARY','ARQ']:
                prep=prepared[sec][dim];catalog=prep['catalog'];active=[m for m in catalog if m+4<=target<=m+18];used=[];reason=None;value=None;mm=max(active)if active else None;count=mm-min(catalog)+1 if active else None;mat=model(mm)if active else None
                if mat:allt.append(mat)
                def fetch(field,lag=0,role='raw'):
                    m=mm-lag;store=prep['annualized']
                    if m not in store:raise Issue('CACHE_EXACT_REPORT_MONTH_ABSENT_'+str(lag))
                    cell=store[m][field];used.extend(dict(r,requested_field=field,requested_calendar_lag=lag)for r in cell['refs'])
                    state=cell['state']
                    if state!='VALID':
                        if state=='SOURCE_MISSING':
                            if role=='at_x':raise Issue('HELD_UNBOUND_HELPER_FALLBACK_'+field)
                            if field=='ebitda':raise Issue('HELD_UNBOUND_NATIVE_DIRECT_HELPER_ALTERNATIVE_'+field)
                            raise Issue('SOURCE_MISSING_RAW_ROLE:'+field+':'+role)
                        raise Issue(state+':'+field+':'+role)
                    v=cell['value']
                    if role=='at_x'and v<0:raise Issue('HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK')
                    return v
                def component(kind,lag=0):
                    if kind=='OP':
                        base=fetch('ebitda',lag)
                        try:rd=fetch('rnd',lag)
                        except Issue as err:
                            if str(err).startswith('SOURCE_MISSING_RAW_ROLE:rnd:raw'):rd=F(0)
                            else:raise
                        return base+rd
                    if kind=='OPE':return fetch('ebitda',lag)-fetch('intexp',lag)
                    if kind=='TOTAL_COST':return fetch('cor',lag)+fetch('opex',lag)
                    raise ValueError(kind)
                try:
                    if not active:raise Issue('NO_ACTIVE_CACHED_REPORT_FOR_AUTHOR_4_18_WINDOW')
                    if name in ['op_at','op_atl1']:
                        lag=12 if name=='op_atl1'else 0
                        if lag and count<=12:raise Issue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
                        den=fetch('assets',lag,role='at_x')
                        if den<=0:raise Issue('SOURCE_POSITIVE_ASSET_REQUIRED')
                        value=component('OP')/den
                    elif name=='opex_at':
                        n=component('TOTAL_COST');d=fetch('assets',role='at_x')
                        if d==0:raise Issue('SOURCE_SAFE_DIV_DENOMINATOR_NULL_MODE1')
                        value=n/d
                    elif name in ['opex_gr1','opex_gr3']:
                        lag=36 if name=='opex_gr3'else 12
                        if count<=lag:raise Issue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(lag))
                        old=component('TOTAL_COST',lag)
                        if old<=0:raise Issue('SOURCE_OLD_TOTAL_COST_NOT_POSITIVE')
                        value=component('TOTAL_COST')/old-1
                    else:
                        lag=36 if name=='ope_gr3a'else 12
                        if count<=lag:raise Issue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(lag))
                        n=component('OPE')-component('OPE',lag);d=fetch('assets',role='at_x')
                        if d<=0:raise Issue('SOURCE_SAFE_DIV_DENOMINATOR_NULL_MODE3')
                        value=n/d
                except Issue as e:reason=str(e)
                allt.extend(dt.datetime.fromisoformat(r['assumed_at'])for r in used)
                branches[dim]=dict(value=value,reason=reason,count=count,reportperiod=str(catalog[mm])if active else None,model_at=mat,used=used)
                branchanswers.append(dict(source_id=source['source_id'],security_id=sec,dimension=dim,**branches[dim]))
            a,b=branches['ARY'],branches['ARQ']
            if a['value']is None:chosen='ARQ';merge='ANNUAL_NULL_TAKE_QUARTERLY'
            elif b['value']is not None and b['reportperiod']>a['reportperiod']:chosen='ARQ';merge='FRESHER_NON_NULL_QUARTERLY'
            else:chosen='ARY';merge='ANNUAL_EQUAL_FRESHER_OR_QUARTERLY_NULL'
            value=branches[chosen]['value'];effective=max(allt)if allt else None
            if value is not None:assert effective<=clock
            answers.append(dict(source_id=source['source_id'],security_id=sec,value=value,chosen=chosen,merge=merge,effective=effective,branches=branches))
    # Only now read D mathematical result artifacts for comparison.
    observed={(r['source_id'],r['security_id']):r for r in read(D/'raw_values.json')};evs={(r['source_id'],r['security_id']):r for r in read(D/'calculation_evidence.json')};diffs=[];comparisons=[]
    for own in answers:
        key=(own['source_id'],own['security_id']);r=observed[key];ev=evs[key];v=own['value']
        if (v is None)!=(r['raw_value']is None):diffs.append([key,'finite/NULL'])
        if own['chosen']!=ev['merged_dimension']or own['merge']!=ev['merge_reason']:diffs.append([key,'merge'])
        if own['effective']!=(dt.datetime.fromisoformat(ev['effective_available_at'])if ev['effective_available_at']else None):diffs.append([key,'max clock'])
        if v is not None:
            if v!=F(ev['exact_rational']):diffs.append([key,'exact Fraction'])
            with localcontext()as ctx:
                ctx.prec=140;expected=Decimal(v.numerator)/Decimal(v.denominator);delta=abs(expected-Decimal(r['raw_value']))
                if delta>Decimal('1e-58')*max(1,abs(expected)):diffs.append([key,'60 digit value serialization'])
        for dim,b in own['branches'].items():
            other=ev['branches'][dim]
            if (b['reason'],b['count'],b['reportperiod'])!=(other['reason'],other['calendar_count'],other['reportperiod']):diffs.append([key,dim,'reason/count/report'])
            if (b['value']is None)!=(other['value']is None):diffs.append([key,dim,'NULL'])
            # D evidence serializes Fraction as rational text.
            if b['value']is not None and b['value']!=F(other['value']):diffs.append([key,dim,'value'])
            left=collections.Counter((u['ordinal'],u['requested_field'],u['requested_calendar_lag'])for u in b['used'])
            right=collections.Counter((u['source_ref']['parquet_physical_ordinal'],u['requested_field'],u['requested_calendar_lag'])for u in other['input_cells'])
            if left!=right:diffs.append([key,dim,'consumed field ordinals'])
        comparisons.append(dict(source_id=key[0],security_id=key[1],finite=v is not None,exact=str(v)if v is not None else None,chosen=own['chosen']))
    assert len(answers)==21 and len(branchanswers)==42
    save('differences.json',dict(count=len(diffs),differences=diffs))
    save('independent_answers.json',dict(results=answers,branches=branchanswers,comparisons=comparisons))
    assert not diffs,diffs[:8]
    assert sum(x['value']is not None for x in answers)==17
    assert before==[bind(p)for p in paths]
    save('input_bindings.json',dict(files=before,after_equal=True,source_body_reads=0,D_math_imports=0))
    save('execution_result.json',dict(status='PASS_SCOPED7_NATIVE_OPERATING_VARIANTS',merged=21,branches=42,finite=17,missing=4,differences=0,guard_before_decode=True,facts_rows=108,quality_rows=108,facts_cache_decodes=1,quality_cache_decodes=1,source_reads=0,ART_rows=0,RSS_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,root_acceptance='PENDING'))
    print('PASS_21_MERGED_42_BRANCHES_17FINITE_4MISSING_ZERO_DIFF',flush=True)
if __name__=='__main__':main()
