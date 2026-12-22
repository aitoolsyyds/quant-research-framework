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
N=H.parent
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
    exec(compile(code,str(path),'exec'),vars(a))
    check('independent_162_exact_sources',set(a.SOURCES)==sources and len(sources)==162)
    doc=panel(a)
    qs=[request(sid,p,period)for period in PERIODS for p in IDS for sid in sorted(sources)]
    hashdoc=lambda d:sha256(json.dumps(d,sort_keys=True,separators=(',',':'),allow_nan=False).encode()).hexdigest()
    def call(d,q):return a.calculate(d,q,expected_input_sha256=hashdoc(d))
    def single(d,s,f=IDS[0],at=None):return call(d,[request(s,f,at=at)])[0][0]
    notice=deepcopy(doc)
    newer=revised(notice,'cashneq','2023-10-06','NEWER_FILING_LATER_REVOKED','VALID','5')
    earlier=revised(notice,'cashneq','2023-09-29','OLDER_FILING_LATE_RESOLUTION','VALID','6',
                    available_at='2023-11-08T21:00:00+00:00')
    warning={k:newer[k] for k in ('security_id','dimension','reportperiod','field')}
    warning.update(available_at='2023-11-07T21:00:00+00:00',locator='ARTIFICIAL:C63_REVIVAL_NOTICE',
                   resolution_locator=earlier['locator'])
    notice['notices'].append(warning)
    # Keep the report active for the requested period and choose clocks on both
    # sides of T2. The November period is accepted by the actual D49 API.
    def get(at):
        return call(notice,[request(CASH,at=at)])[0][0]
    def evidence(r):
        return dict(raw=str(r['raw_value']),state=r['state'],reason=r['reason'],
                    clock=r['latest_input_available_at'],
                    cash_uses=[w['source_ref']for w in r['used']if w.get('field')=='cashneq'])
    try:
        before=get('2023-11-08T20:59:59+00:00')
        after=get('2023-11-08T21:00:00+00:00')
        check('notice_still_active_just_before_late_resolution',before['state']=='HELD' and
              any(warning['locator'] in ref['notice_locators']for ref in evidence(before)['cash_uses']),evidence(before))
        has_revived=after['state']=='FINITE' and after['raw_value']==F(5,vals(2023,6,0)['assets']) and any(
                newer['locator'] in ref['version_locators'] and not ref['notice_locators'] for ref in evidence(after)['cash_uses'])
        check('earlier_filing_resolution_cannot_revive_later_revoked_version',not has_revived,evidence(after))
        TRACE['notice']={'before':evidence(before),'after':evidence(after),
            'older_resolution_locator':earlier['locator'],'older_resolution_available_at':earlier['available_at'],
            'revoked_newer_locator':newer['locator'],'notice_effective_at':warning['available_at'],'revived':has_revived}
    except ValueError as exc:
        check('notice_older_filing_explicitly_rejected','EXACT_LATER_CORRECTION' in str(exc),str(exc))
    cut=deepcopy(doc)
    cut['sessions']=[r for r in cut['sessions'] if r[0]<'2023-10-31']
    try:
        cut_rows,_=call(cut,[request(GROWTH),request(CASH)])
        TRACE['truncated_sessions']={'outcome':'ROWS','states':[(r['source_id'],r['state'],r['reason'])for r in cut_rows]}
    except ValueError as exc:
        TRACE['truncated_sessions']={'outcome':'EXPLICIT_WHOLE_CALL_ERROR','error':str(exc)}
    check('missing_required_model_clock_explicit_not_imputed',
          TRACE['truncated_sessions'].get('error')=='REQUIRED_MODEL_CLOCK_MISSING',TRACE['truncated_sessions'])
    asset=call(doc,[request(GROWTH,period='202106',at='2021-06-01T21:00:00+00:00')])[0][0]
    check('asset_branch_future_model_clock_held',asset['state']=='HELD' and asset['raw_value'] is None and
          asset['reason']=='REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL',
          {'state':asset['state'],'reason':asset['reason'],'latest':asset['latest_input_available_at']})
    by_diff={}
    for sid in a.SOURCES:
        context=set((a.B36.SPECS[sid].get('source_entry')or{}).get('numeric_fields',['assets']))
        guarded=set(a.EFFECTIVE[sid])
        if context!=guarded:by_diff[sid]={'numeric_only':sorted(context-guarded),'guard_only':sorted(guarded-context)}
    TRACE['effective_vs_numeric_fields']={'differing_sources':len(by_diff),'differences':by_diff}
    check('all_162_effective_fields_match_numeric_context',not by_diff,{'differing_sources':len(by_diff)})
    TRACE.update(actual_financial_reads=0,numeric_old_fixture_or_result_reads=0,effects=0)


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
