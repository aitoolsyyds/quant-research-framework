"""D49 independent synthetic finance acceptance. No frozen output values."""
from calendar import monthrange
from collections import Counter
from copy import deepcopy
from datetime import date, datetime, timedelta
from fractions import Fraction as F
from hashlib import sha256
from pathlib import Path
import importlib.util
import json
import os
import random
import resource
import sys
import time
import traceback

H=Path(__file__).resolve().parent
N=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1')
BOARD=N.parents[1]
D=N/'D_财报162跨日期人工输入适配_v49'
B=N/'B_REAL财报162共享接入_v36'
S1=N/'D_财报155上下文缺失与合并修复_v31'
S2=N/'D_有符号角色七项共享上下文_v32'
IDX=N/'B_正式范围八类最小适配审计_v47/source_index527.json'
IDS=('ARTIFICIAL:C63_VISTA','ARTIFICIAL:C63_HARBOR')
PERIODS={'202111':'2021-12-03T21:00:00+00:00','202311':'2023-12-05T21:00:00+00:00'}
CASH='JKP153:cash_at'
OP='JKP153:op_at'
GROSS='OSAP:2026.10:GPlag'
QGROSS='OSAP:2026.10:GPlag_q'
GROWTH='OSAP:2026.10:AssetGrowth'
CHECKS=[]
TRACE={}
ALLOWED=set()
READS=Counter()
READ_BYTES=0
DENIED=[]


def hook(event,args):
    global READ_BYTES
    if event!='open' or not isinstance(args[0],(str, bytes,os.PathLike)):return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(BOARD) or p.is_relative_to(H):return
    if p.suffix=='.pyc' and not p.exists():return
    if p not in ALLOWED:
        DENIED.append(str(p))
        raise ValueError('OUTSIDE_C63_PUBLIC_READSET:'+str(p))
    size=p.stat().st_size
    if READ_BYTES+size>64*2**20:raise ValueError('CONTROL_CAP_BEFORE_OPEN')
    READ_BYTES+=size
    READS[str(p)]+=1


def metadata(p):
    ALLOWED.add(p)
    return json.loads(p.read_bytes())


def check(name,ok,detail=None):
    CHECKS.append(dict(name=name,passed=bool(ok),detail=detail))


def clock(d):
    return str(d)+'T21:00:00+00:00'


def next_weekday(d):
    d+=timedelta(days=1)
    while d.weekday()>=5:d+=timedelta(days=1)
    return d


def vals(y,m,k):
    t=y-2014
    return dict(assets=200+17*t+m+31*k,cashneq=30+2*t+m+5*k,
                revenue=90+5*t+2*m+11*k,cor=40+m+2*k,ebitda=9+2*t+m+4*k,
                rnd=None,opex=13+m+k,intexp=2+k,ebt=17+t,taxexp=3+k)


def panel(a):
    out=dict(origin='ARTIFICIAL',accounting=dict(a.ACCOUNTING),identities={},field_units={f:dict(a.UNIT_FIELDS) for f in a.FIELD_UNION},
             reports=[],vintages=[],notices=[],sessions=[])
    start=date(2013,12,30)
    out['sessions']=[[str(d),clock(d)] for i in range((date(2026,12,31)-start).days+1)
                     if (d:=start+timedelta(days=i)).weekday()<5]
    for k,sid in enumerate(IDS):
        issuer=f'ARTIFICIAL:C63_ISSUER_{k}'
        ccy=('EUR','JPY')[k]
        out['identities'][sid]=dict(issuer_id=issuer,currency=ccy,
                 entity_scope='NATIVE_REPORTED_ENTITY_NO_CROSS_CLASS_BRIDGE',complete_report_catalog=True)
        for y in range(2015,2025):
            for dim,mon in [('ARY',12),('ARQ',3),('ARQ',6),('ARQ',9),('ARQ',12)]:
                if k==1 and dim=='ARQ' and (y,mon)==(2023,3):continue
                add_report(out,a,sid,k,y,dim,mon)
    return out


def add_report(doc,a,sid,k,y,dim,mon):
    day=date(y,mon,monthrange(y,mon)[1])
    filing=day+timedelta(days=47)
    fp=f'{y}-FY' if dim=='ARY' else f'{y}-Q{mon//3}'
    stem=f'{sid}:{dim}:{day}'
    report=dict(security_id=sid,dimension=dim,reportperiod=str(day),fiscalperiod=fp,known_at=clock(filing),locator=stem)
    doc['reports'].append(report)
    fields=vals(y,mon,k)
    for i,f in enumerate(a.FIELD_UNION):
        value=fields.get(f,4+i+y-2014)
        doc['vintages'].append(dict(security_id=sid,issuer_id=doc['identities'][sid]['issuer_id'],currency=doc['identities'][sid]['currency'],
          dimension=dim,reportperiod=str(day),fiscalperiod=fp,field=f,filing_day=str(filing),knowledge_at_unused=None,
          available_at=clock(next_weekday(filing)),known_at=clock(filing),quality='SOURCE_MISSING' if value is None else 'VALID',
          value=None if value is None else str(value),locator=f'{stem}:{f}:ORIGINAL',actual_published_at=None,actual_available_at=None))
        doc['vintages'][-1].pop('knowledge_at_unused')


def index(rows):
    return {(r['source_id'],r['security_id'],r['period_id']):r for r in rows}


def request(source,sid=IDS[0],period='202311',at=None):
    return dict(source_id=source,security_id=sid,period_id=period,signal_at=at or PERIODS[period])


def revised(doc,field,filing_day,suffix,quality,value,**overrides):
    original=next(f for f in doc['vintages']if (f['security_id'],f['dimension'],f['reportperiod'],f['field'])==
                 (IDS[0],'ARQ','2023-06-30',field))
    day=date.fromisoformat(filing_day)
    new=dict(original,filing_day=filing_day,available_at=clock(next_weekday(day)),known_at=clock(day),
             locator=original['locator']+':'+suffix,quality=quality,value=value)
    new.update(overrides)
    doc['vintages'].append(new)
    return new


def verify():
    sys.addaudithook(hook)
    man=D/'delivery_manifest.json'
    ALLOWED.add(man)
    content=man.read_bytes()
    assert sha256(content).hexdigest()=='355de1f9b00d575198498d73c26651c7249cbf89c2dd0649aaa83f24bdc872bd'
    pins={Path(x['path']):x for x in json.loads(content)['files']}
    check('D49_10_frozen_sizes',len(pins)==10 and all(p.stat().st_size==r['bytes'] for p,r in pins.items()))
    path=D/'adapter.py'
    ALLOWED.add(path)
    code=path.read_bytes()
    assert len(code)==pins[path]['bytes'] and sha256(code).hexdigest()==pins[path]['sha256']
    ALLOWED.update([B/'bridge.py',S1/'fiscal_context.py',S1/'specs.json',S2/'specs.json',
                    N/'B_财报162输出单位边界_v43/unit_mapping.json'])
    cp=metadata(B/'public_metadata_checkpoint/index.json')
    # B36's unchanged preflight validates its own pinned public registry. Other
    # matrix/spec/report artefacts outside the actual module call stay unopened.
    ALLOWED.update(Path(x['local_path']) for x in cp)
    for folder in [S1,S2]:
        ALLOWED.update(Path(x['path']) for x in metadata(folder/'input_manifest.json')['files'])
    spec32=metadata(S2/'specs.json')
    ALLOWED.update(Path(spec32[k]['path']) for k in ['source_contract','adoption','base_entry'])
    sources={r['source_id'] for r in metadata(IDX)['rows']if r['family']=='FISCAL162'}
    loader=importlib.util.spec_from_loader('c63_adapter',loader=None)
    a=importlib.util.module_from_spec(loader)
    a.__file__=str(path)
    sys.modules[a.__name__]=a
    fixdir=N/'D_财报非依赖通知解除修复_v51'
    fixmanifest=fixdir/'delivery_manifest.json'
    ALLOWED.add(fixmanifest)
    fixraw=fixmanifest.read_bytes()
    assert sha256(fixraw).hexdigest()=='6be28f7cbae737c796087a6bcba12cb466a47199b9739b1861878679f7517f98'
    fp=next(x for x in json.loads(fixraw)['files'] if Path(x['path']).name=='adapter.py')
    fixpath=fixdir/'adapter.py'
    ALLOWED.add(fixpath)
    fixcode=fixpath.read_bytes()
    assert len(fixcode)==fp['bytes'] and sha256(fixcode).hexdigest()==fp['sha256']
    a.__file__=str(fixpath)
    exec(compile(fixcode,str(fixpath),'exec'),vars(a))
    a=a.base
    check('independent_162_exact_sources',set(a.SOURCES)==sources and len(sources)==162)
    doc=panel(a)
    qs=[request(sid,p,period)for period in PERIODS for p in IDS for sid in sorted(sources)]
    hashdoc=lambda d:sha256(json.dumps(d,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
    def call(d,q):return a.calculate(d,q,expected_input_sha256=hashdoc(d))
    def single(d,s,f=IDS[0],at=None):return call(d,[request(s,f,at=at)])[0][0]
    rows,receipt=call(doc,qs)
    main=index(rows)
    expected={(s,p,t)for s in sources for p in IDS for t in PERIODS}
    check('648_unique_complete_keys',len(rows)==len(main)==648 and set(main)==expected)
    check('rational_exact_and_actual_publication_unknown',all(r['raw_kind']=='rational_exact'
      and r['actual_available_at'] is None and r['actual_published_at'] is None and
      ((type(r['raw_value']) is F and F(int(r['raw_numerator']),int(r['raw_denominator']))==r['raw_value'])
       if r['state']=='FINITE' else r['raw_value'] is None) for r in rows))
    check('all_finite_clocks_within_signal',all(r['latest_input_available_at'] and
         datetime.fromisoformat(r['latest_input_available_at'])<=datetime.fromisoformat(r['signal_available_at']) for r in rows if r['state']=='FINITE'))
    state_counts=Counter(r['state'] for r in rows)
    check('finite_null_held_all_preserved',{'FINITE','SOURCE_NULL','HELD'}<=set(state_counts),dict(state_counts))
    check('currency_entity_native_per_security',all(r['native_reporting_currency']==('EUR' if r['security_id']==IDS[0]else'JPY') for r in rows))
    check('shared_four_contexts',receipt['contexts']==4)
    for period in PERIODS:
        y=int(period[:4])
        for k,p in enumerate(IDS):
            current=vals(y,6,k); annual=vals(y-1,12,k); year_lag=vals(y-2,12,k)
            wanted={CASH:F(current['cashneq'],current['assets']), GROWTH:F(annual['assets'],year_lag['assets'])-1,
              GROSS:F(annual['revenue']-annual['cor'],year_lag['assets'])}
            if not(k==1 and y==2023):
                q1=vals(y,3,k)
                wanted[QGROSS]=F(current['revenue']-current['cor'],q1['assets'])
                wanted[OP]=F(sum(vals(yr,m,k)['ebitda'] for yr,m in [(y-1,9),(y-1,12),(y,3),(y,6)]),current['assets'])
            for source,num in wanted.items():
                r=main[source,p,period]
                check(f'exact_fraction_{source}_{period}_{k}',r['raw_value']==num,{'expected':str(num),'got':str(r['raw_value']),'state':r['state']})
    missing=main[OP,IDS[1],'202311']
    check('strict_four_quarters_no_gap_fill',missing['state']=='HELD' and 'STRICT_FOUR_QUARTER' in missing['reason'],missing['reason'])
    early=[q for q in qs if q['period_id']=='202111']
    chopped=deepcopy(doc)
    cutoff=PERIODS['202111']
    chopped['reports']=[r for r in chopped['reports']if r['known_at']<=cutoff]
    chopped['vintages']=[r for r in chopped['vintages']if r['known_at']<=cutoff]
    partial=index(call(chopped,early)[0])
    check('future_known_reports_do_not_change_early_values_or_proof',partial=={k:r for k,r in main.items()if k[-1]=='202111'})
    chunks={}
    for period in reversed(PERIODS):
        for p in reversed(IDS):
            selected=[q for q in reversed(qs)if q['period_id']==period and q['security_id']==p]
            chunks.update(index(call(doc,selected)[0]))
    check('by_date_id_request_chunks_equal_all_648',chunks==main)
    perm=deepcopy(doc)
    for axis in ('reports','vintages'):
        random.Random(2031).shuffle(perm[axis])
    check('input_row_shuffle_equal_all_648',index(call(perm,qs)[0])==main)
    bad=deepcopy(doc)
    rev=revised(bad,'cashneq','2023-10-03','BAD','REJECTED_QUALITY',None)
    r=single(bad,CASH)
    check('latest_bad_no_fallback_exact_ref',r['state']=='HELD'and r['raw_value'] is None and
          any(rev['locator']in x['source_ref'].get('version_locators',[]) for x in r['used']),r['reason'])
    check('latest_bad_cash_does_not_contaminate_signed_OP',single(bad,OP)==main[OP,IDS[0],'202311'])
    same=revised(bad,'cashneq','2023-10-03','SAME_FILING','VALID','988')
    r=single(bad,CASH)
    check('same_filing_conflict_retains_both_locators',r['state']=='HELD' and any(
          x['source_ref'].get('selection_reason')=='AMBIGUOUS_LATEST_FILING' and
          set(x['source_ref'].get('version_locators',[]))=={rev['locator'],same['locator']} for x in r['used']),r['reason'])
    nc=deepcopy(doc)
    revised(nc,'cashneq','2023-10-02','CLOCK_UNKNOWN','HELD_UNKNOWN',None,available_at=None)
    r=single(nc,CASH)
    check('known_uncocked_no_fallback',r['state']=='HELD' and any(x['source_ref'].get('selection_reason')=='UNCLOCKED_KNOWN_VINTAGE'for x in r['used']))
    notice=deepcopy(doc)
    fixed=revised(notice,'cashneq','2023-12-04','EXACT_CORRECTION','VALID','73')
    no={k:fixed[k] for k in ('security_id','dimension','reportperiod','field')}
    no.update(available_at='2023-11-20T21:00:00+00:00',locator='ARTIFICIAL:C63_CASH_NOTICE',resolution_locator=fixed['locator'])
    notice['notices'].append(no)
    a1=single(notice,CASH,at='2023-12-04T21:00:00+00:00')
    a2=single(notice,CASH)
    check('notice_still_active_before_correction_clock',a1['state']=='HELD' and any(
          no['locator'] in x['source_ref'].get('notice_locators',[]) for x in a1['used']))
    check('notice_expires_at_exact_valid_correction_clock',
          a2['raw_value']==F(73,vals(2023,6,0)['assets']) and a2['latest_input_available_at']==fixed['available_at'] and
          any(fixed['locator'] in x['source_ref'].get('version_locators',[]) for x in a2['used']))
    check('notice_scope_local_signed_OP',single(notice,OP)==main[OP,IDS[0],'202311'])
    unit=deepcopy(doc)
    unit['field_units']['ebitda']['consumer_scale_power10']=3
    check('wrong_signed_role_unit_rejects_OP_only',single(unit,OP)['state']=='REJECTED'and single(unit,CASH)==main[CASH,IDS[0],'202311'])
    change=deepcopy(doc)
    revised(change,'ebitda','2023-12-04','LOCAL_EBITDA','VALID','101')
    check('late_irrelevant_clock_does_not_enter_CASH',single(change,CASH)==main[CASH,IDS[0],'202311'])
    changed_op=single(change,OP)
    base_op=main[OP,IDS[0],'202311']
    check('late_required_clock_and_signed_operand_affect_OP',
          changed_op['raw_value']==base_op['raw_value']+F(101-vals(2023,6,0)['ebitda'],vals(2023,6,0)['assets'])
          and changed_op['latest_input_available_at']=='2023-12-05T21:00:00+00:00')
    for field,value in [('currency','CAD'),('issuer_id','ARTIFICIAL:C63_OTHER_ISSUER')]:
        malformed=deepcopy(doc)
        malformed['vintages'][0][field]=value
        try:single(malformed,CASH)
        except ValueError as exc:check('wrong_'+field+'_rejected','CROSS_ENTITY_CURRENCY_OR_PERIOD' in str(exc),str(exc))
        else:check('wrong_'+field+'_rejected',False)
    revoked=deepcopy(doc)
    newer=revised(revoked,'cashneq','2023-10-06','CTL_REVOKED_NEWER','VALID','5')
    earlier=revised(revoked,'cashneq','2023-09-29','CTL_OLDER_LATE','VALID','6',available_at='2023-11-08T21:00:00+00:00')
    warning={k:newer[k] for k in ('security_id','dimension','reportperiod','field')}
    warning.update(available_at='2023-11-07T21:00:00+00:00',locator='ARTIFICIAL:CTL_REVIVAL_NOTICE',resolution_locator=earlier['locator'])
    revoked['notices'].append(warning)
    before=single(revoked,CASH,at='2023-11-08T20:59:59+00:00')
    after=single(revoked,CASH,at='2023-11-08T21:00:00+00:00')
    check('CTL_notice_before_invalid_resolution_HELD',before['state']=='HELD' and before['raw_value'] is None)
    check('CTL_older_late_cannot_revive_revoked_version',after['state']=='HELD' and after['raw_value'] is None,{'state':after['state'],'raw':str(after['raw_value'])})
    check('CTL_failed_resolution_clock_does_not_regress',datetime.fromisoformat(after['latest_input_available_at'])>=datetime.fromisoformat('2023-11-08T21:00:00+00:00'))
    TRACE.update(states=dict(state_counts),distinct_keys=len(main),artificial_vintages=len(doc['vintages']),
                 artificial_reports=len(doc['reports']),B36_public_read_paths=len(a.B36.PUBLIC_READS),
                 numeric_old_fixture_or_result_reads=0,actual_financial_reads=0,effects=0)


if __name__=='__main__':
    start=time.monotonic()
    print(json.dumps(dict(stage='START',pid=os.getpid())),flush=True)
    try:verify()
    except Exception as exc:TRACE.update(error=str(exc),exception=traceback.format_exc())
    rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024)
    failed=[x['name'] for x in CHECKS if not x['passed']]
    outcome=2 if failed or 'exception'in TRACE or rss>1024**3 else 0
    summary=dict(status='ISSUES' if outcome else 'PASS_ARTIFICIAL_SCOPE',native_exit=outcome,pid=os.getpid(),
       elapsed_s=time.monotonic()-start,rss_peak_bytes=rss,control_bytes=READ_BYTES,checks=len(CHECKS),failed=failed,details=TRACE)
    for name,obj in [('result',summary),('checks',CHECKS),('read_ledger',{'opens':dict(READS),'explicit_control_bytes':READ_BYTES,'denied':DENIED})]:
        with (H/(os.getenv('C63_TRIAL','')+name+'.json')).open('x') as f:json.dump(obj,f,ensure_ascii=False,indent=2,default=str)
    print(json.dumps(summary,ensure_ascii=False),flush=True)
    sys.exit(outcome)
