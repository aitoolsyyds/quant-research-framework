"""Independent V18 only. One shared accepted108 cache+quality projection after guard."""
from pathlib import Path
from fractions import Fraction as F
from decimal import Decimal,localcontext
import bisect,calendar,collections,csv,dataclasses,datetime as dt,gzip,hashlib,importlib.util,json,sys,resource
import pyarrow as pa
import pyarrow.parquet as pq
sys.path.insert(0,'/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_D长变化单季V18独立复核_v1')
from stat_reference import Issue,stats_from_ratios,sales_surprise
H=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/C_D长变化单季V18独立复核_v1');OUT=Path(__file__).resolve().parent;D=H.parent/'D_JKP长变化单季统计算子_v18';B=H.parents[2];P=B/'研究推进_2026-12-01';STAGE=P/'阶段5顺序数据验收/A_阶段5统一入口收尾_v1'
def read(p):return json.loads(p.read_text())
def bind(p):return dict(path=str(p),bytes=p.stat().st_size,sha256=hashlib.sha256(p.read_bytes()).hexdigest())
def save(n,x):(OUT/n).write_text(json.dumps(x,ensure_ascii=False,indent=2,default=str)+'\n')
def mo(day):return day.year*12+day.month-1

def main():
    if not(D/'READY.json').exists()or not(D/'delivery_manifest.json').exists():raise RuntimeError('WAIT_D_FROZEN_READY_NO_CACHE_READ')
    c=read(D/'batch_contract.json');ready=read(D/'READY.json');assert bind(Path(ready['manifest']['path']))==ready['manifest']
    for pin in read(D/'delivery_manifest.json')['files']:assert bind(Path(pin['path']))==pin
    closure=c['closure_evidence'];receipt=read(Path(closure['receipt']['path']));statepath=Path(receipt['state']['path']);state=read(statepath);rootcache=read(Path(closure['controller']['path']))
    for pin in closure.values():
        if isinstance(pin,dict)and 'path'in pin:assert bind(Path(pin['path']))==pin
    assert bind(statepath)==receipt['state'];assert bind(Path(receipt['spec']['path']))==receipt['spec']
    sourcepaths={str((statepath.parent/p['facts']['path']).resolve())for p in state['committed_parts']}
    observed={r['path']for r in receipt['per_file_reads']}
    assert state['status']=='COMPLETE'and len(sourcepaths)==177 and observed==sourcepaths
    assert all(r['open_count']==1 for r in receipt['per_file_reads'])and sum(r['RGs']for r in receipt['per_file_reads'])==528
    assert receipt['counters']['selected_rows']==rootcache['rows']==108
    assert receipt['counters']['physical_decoded_rows']==state['committed_rows']==3240442
    auth=read(Path(receipt['authorization']['path']));assert auth['selection']==dict(native_ids=[107345,108317,108939],dimensions=['ARY','ARQ','ART'],decision_at='2021-01-04T21:00:00+00:00')
    worker=Path(closure['worker']['path']).read_text()
    for marker in ["for part in state['committed_parts']:","for rg in range(f.num_row_groups):","pc.is_in(t['ticker']","pc.is_in(t['dimension']","pc.is_null(t['date'])","pc.less_equal(t['date'],pa.scalar(cutoff))"]:assert marker in worker
    save('selector_closure_check.json',dict(status='PASS_CLOSED_DECLARED_CURRENT_TICKER_SELECTOR',receipt=closure['receipt'],worker=closure['worker'],controller=closure['controller'],committed_parts=177,allparts_exactly_covered=True,RGs=528,selected_rows=108,selection=auth['selection'],no_reportmonth_numeric_validity_filter=True,limits='Currentticker/native snapshot only; not earlieraliases/otherissuer/Compustat cohort. Logical joinNULLwithinthisboundprojection, not literalNULLrawcell.',no_source_RG_reread=True))
    # Actual approved guard before cache/quality decode.
    sys.path.insert(0,str(STAGE));sp=importlib.util.spec_from_file_location('C_V18_real_guard',STAGE/'reader.py');module=importlib.util.module_from_spec(sp);sp.loader.exec_module(module);reader=module.Stage5Reader();identity=reader.guard_identity();assert identity==read(D/'actual_guard_evidence.json')['identity']
    approval=B/'中控/新中控接手_2026-12-01/阶段5总体中控验收_v1.json';guard=[]
    for source in c['sources']:
        for role in source['role_bindings']:
            result=reader.read_for_use(source['source_id'],role['input'],purpose='stage6_numeric_validation',**identity,binding={'fields':role['actual_fields']},stage5_approval={'path':str(approval),'sha256':bind(approval)['sha256']})
            assert result.allowed;guard.append(dataclasses.asdict(result))
    save('guard_before_decode.json',dict(status='PASS_8_ACTUAL_ROLE_GUARDS',identity=identity,decisions=guard,before_fact_or_quality_decode=True,at_utc=dt.datetime.now(dt.timezone.utc).isoformat()))
    cal=B/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz';master=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/security_master_native.csv';notices=B/'研究数据/Sharadar研究适用性审查_2026-12-01/derived/financial_nonreliance_notices.csv'
    cache=Path(c['input_cache']['path']);qualityfile=Path(c['quality_cache']['path']);refpath=Path(c['source_refs']['path'])
    paths=[p for p in D.iterdir()if p.is_file()]+[cache,qualityfile,refpath,cal,master,notices,statepath,Path(receipt['spec']['path']),Path(closure['receipt']['path']),Path(closure['worker']['path']),Path(closure['controller']['path']),Path(c['public_source']['path'])];paths=list(dict.fromkeys(paths));before=[bind(p)for p in paths]
    for key in ['input_cache','quality_cache','source_refs','public_source','quality_acceptance']:assert bind(Path(c[key]['path']))['sha256']==c[key]['sha256']
    with gzip.open(cal,'rt')as f:calendarrows=list(csv.DictReader(f))
    days=[dt.date.fromisoformat(r['session_date'])for r in calendarrows];closes=[dt.datetime.fromisoformat(r['close'])for r in calendarrows]
    def nxt(day):return closes[bisect.bisect_right(days,day)]
    def model(mm):
        y,m=divmod(mm+4,12);return nxt(dt.date(y,m+1,calendar.monthrange(y,m+1)[1]))
    clock=dt.datetime.fromisoformat(c['decision_at']);target=2020*12+11
    with master.open()as f:masters={r['security_id']:r for r in csv.DictReader(f)}
    with notices.open()as f:notice_rows=list(csv.DictReader(f))
    refs={r['parquet_physical_ordinal']:r for r in read(refpath)};fields=['assets','gp','revenue','cor','ncfo'];controls=['ticker','dimension','date','reportperiod','fiscalperiod']
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    data=pq.read_table(cache,columns=controls+['lastupdated','parquet_physical_ordinal']+fields).to_pylist()
    qfields=controls+['domain__'+k for k in controls]+fields+['domain__'+k for k in fields]
    qq=pq.read_table(qualityfile,columns=['parquet_physical_ordinal']+qfields).to_pylist();quality={r['parquet_physical_ordinal']:r for r in qq};assert len(data)==len(qq)==108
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
                    for field in ['gp','revenue','cor','ncfo']:
                        pieces=[records[m][field]for m in window];state='CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT'if not continuous else next((v['state']for v in pieces if v['state']!='VALID'),'VALID')
                        annualized[mm][field]=dict(state=state,value=sum((p['value']for p in pieces),F(0))if state=='VALID'else None,refs=[r for p in pieces for r in p['refs']])
            branches[dim]=dict(raw=records,annualized=annualized,catalog=catalog)
        prepared[sec]=branches
    answers=[];branchanswers=[]
    for source in c['sources']:
        name=source['name']
        for pid in c['fixed_native_ids']:
            sec='SHARADAR:'+str(pid);branches={};allt=[]
            for dim in ['ARY','ARQ']:
                prep=prepared[sec][dim];catalog=prep['catalog'];active=[m for m in catalog if m+4<=target<=m+18];used=[];logical=[];stats={};reason=None;value=None;mm=max(active)if active else None;count=mm-min(catalog)+1 if active else None;mat=model(mm)if active else None
                if mat:allt.append(mat)
                def fetch(field,lag=0,quarter=False,role='raw'):
                    m=mm-lag;store=prep['raw']if quarter else prep['annualized']
                    if m not in store:
                        if quarter:
                            logical.append(dict(field=field,lag=lag,reportmonth=m,physical_ordinal=None,enum=None));return None
                        raise Issue('CACHE_EXACT_REPORT_MONTH_ABSENT_'+str(lag))
                    cell=store[m][field];used.extend(cell['refs'])
                    if cell['state']!='VALID':
                        if quarter and cell['state']=='SOURCE_MISSING':
                            if field=='ncfo':raise Issue('HELD_QUARTER_NCFO_FALLBACK_IBQ_DP_WCAPT_UNBOUND')
                            return None
                        prefix='HELD_UNBOUND_HELPER_FALLBACK_'if role=='at_x'and cell['state']=='SOURCE_MISSING'else cell['state']
                        raise Issue(prefix+':'+field+':'+role)
                    v=cell['value']
                    if role=='at_x'and v<0:raise Issue('HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK')
                    if not quarter and field=='revenue'and v<0:raise Issue('HELD_NEGATIVE_SALE_UNBOUND_REVT_ALTERNATIVE')
                    return v
                def gp(lag):
                    if dim=='ARY':
                        try:return fetch('gp',lag)
                        except Issue as error:
                            if not str(error).startswith('SOURCE_MISSING'):raise
                    return fetch('revenue',lag)-fetch('cor',lag)
                try:
                    if not active:raise Issue('NO_ACTIVE_CACHED_REPORT_FOR_AUTHOR_4_18_WINDOW')
                    if name in ['gmar_ch5','gpoa_ch5']:
                        if count<=60:raise Issue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_60')
                        field='revenue'if name=='gmar_ch5'else'assets';role='raw'if field=='revenue'else'at_x';den=fetch(field,role=role)
                        if den<=0:raise Issue('SOURCE_CURRENT_RATIO_DEN_NOT_POSITIVE')
                        first=gp(0)/den;denold=fetch(field,60,role=role)
                        if denold<=0:raise Issue('SOURCE_OLD_RATIO_DEN_NOT_POSITIVE')
                        value=first-gp(60)/denold
                    elif dim=='ARY':raise Issue('SOURCE_ANNUAL_SINGLE_QUARTER_FIELDS_EXPLICIT_NULL')
                    elif name=='ocfq_saleq_std':
                        if count<=45:raise Issue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_45')
                        ratios=[]
                        for lag in range(0,48,3):
                            sale=fetch('revenue',lag,True)
                            if sale is None or sale<=0:ratios.append(None);continue
                            cash=fetch('ncfo',lag,True);ratios.append(cash/sale if cash is not None else None)
                        value,stats=stats_from_ratios(ratios);stats['lags']=list(range(0,48,3))
                    else:
                        if count<=36:raise Issue('CACHE_CALENDAR_HISTORY_NOT_ABOVE_36')
                        now=fetch('revenue',0,True);old=fetch('revenue',12,True)
                        if now is None or old is None:raise Issue('SOURCE_CURRENT_D12_SALES_NULL')
                        deltas=[]
                        for lag in range(3,27,3):
                            a=fetch('revenue',lag,True);b=fetch('revenue',lag+12,True);deltas.append(a-b if a is not None and b is not None else None)
                        value,stats=sales_surprise(now-old,deltas);stats['past_lags']=list(range(3,27,3))
                except Issue as error:reason=str(error)
                allt.extend(dt.datetime.fromisoformat(r['assumed_at'])for r in used)
                branches[dim]=dict(value=value,reason=reason,count=count,reportperiod=str(catalog[mm])if active else None,model_at=mat,used=used,logical=logical,statistics=stats)
                branchanswers.append(dict(source_id=source['source_id'],security_id=sec,dimension=dim,**branches[dim]))
            a,b=branches['ARY'],branches['ARQ']
            if a['value']is None:chosen='ARQ';merge='ANNUAL_NULL_TAKE_QUARTERLY'
            elif b['value']is not None and b['reportperiod']>a['reportperiod']:chosen='ARQ';merge='FRESHER_NON_NULL_QUARTERLY'
            else:chosen='ARY';merge='ANNUAL_EQUAL_FRESHER_OR_QUARTERLY_NULL'
            value=branches[chosen]['value'];effective=max(allt)if allt else None
            if value is not None:assert effective<=clock
            answers.append(dict(source_id=source['source_id'],security_id=sec,value=value,chosen=chosen,merge=merge,effective=effective,branches=branches))
    # Compare only after independent calculations; no D math/oracle imports.
    observed={(r['source_id'],r['security_id']):r for r in read(D/'raw_values.json')};evidence={(r['source_id'],r['security_id']):r for r in read(D/'calculation_evidence.json')};diffs=[];comparisons=[]
    for own in answers:
        k=(own['source_id'],own['security_id']);r=observed[k];ev=evidence[k];value=own['value']
        if (value is None)!=(r['raw_value']is None):diffs.append([k,'finite/NULL'])
        if own['chosen']!=ev['merged_dimension']or own['merge']!=ev['merge_reason']:diffs.append([k,'merge'])
        if own['effective']!=(dt.datetime.fromisoformat(ev['effective_available_at'])if ev['effective_available_at']else None):diffs.append([k,'clock'])
        delta=None
        if value is not None:
            if isinstance(value,F):
                if value!=F(ev['exact_rational']):diffs.append([k,'exact rational'])
            with localcontext()as ctx:
                ctx.prec=140;expected=Decimal(value.numerator)/Decimal(value.denominator)if isinstance(value,F)else value;delta=abs(expected-Decimal(r['raw_value']));limit=Decimal('1e-58')*max(1,abs(expected))
                if delta>limit:diffs.append([k,'Decimal serialization/value',str(delta)])
        for dim,v in own['branches'].items():
            other=ev['branches'][dim]
            if (v['count'],v['reportperiod'],v['reason'])!=(other['calendar_count'],other['reportperiod'],other['reason']):diffs.append([k,dim,'metadata/reason'])
            if v['statistics']:
                os=other['window_statistics'];ss=v['statistics']
                if ss['n']!=os['effective_n']or ss['mean']!=F(os['mean_rational'])or ss['variance']!=F(os['variance_rational']):diffs.append([k,dim,'exact mean/variance/n'])
        comparisons.append(dict(source_id=k[0],security_id=k[1],finite=value is not None,chosen=own['chosen'],decimal_abs_difference=delta,exact_or_SD120_expected=str(value)))
    assert len(answers)==12
    save('differences.json',dict(count=len(diffs),differences=diffs));save('independent_answers.json',dict(results=answers,branches=branchanswers,comparisons=comparisons,variance_method='Fraction centered squared deviations/(n-1),sqrtDecimal120'))
    assert not diffs,diffs
    assert sum(a['value']is not None for a in answers)==4
    assert before==[bind(p)for p in paths]
    save('input_bindings.json',dict(files=before,after_equal=True,projection_fields=fields,source_body_reads=0,D_math_or_oracle_imports=0))
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;rss=rss if sys.platform=='darwin'else rss*1024
    save('execution_result.json',dict(status='PASS_SCOPED4_FINITE8_NULL',guard_before_decode=True,facts_cache_rows=108,quality_rows=108,facts_RG_decodes=1,quality_RG_decodes=1,merged_cases=12,finite=4,NULL_or_missing=8,differences=0,RSS_bytes=rss,at_utc=dt.datetime.now(dt.timezone.utc).isoformat(),root_acceptance='PENDING'))
    print(json.dumps(dict(status='PASS',cases=12,finite=4,NULL=8,differences=0,guard_before_decode=True,RSS=rss),ensure_ascii=False),flush=True)
if __name__=='__main__':main()
