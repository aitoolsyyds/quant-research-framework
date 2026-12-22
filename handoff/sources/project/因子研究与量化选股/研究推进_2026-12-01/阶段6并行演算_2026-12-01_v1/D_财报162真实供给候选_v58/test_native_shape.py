"""Independent literal boundary answers on native-shaped Arrow fixtures. No source bodies."""
from collections import Counter
from datetime import date, datetime, timezone
from decimal import Decimal
from fractions import Fraction
import hashlib
import importlib.util
from importlib.machinery import SourceFileLoader
import json
import os
from pathlib import Path
import resource
import sys

import pyarrow as pa
import native_supply as n

H=Path(__file__).resolve().parent
B=H.parent
PROJECT=B.parents[2]
D51=B/'D_财报非依赖通知解除修复_v51'
D49=B/'D_财报162跨日期人工输入适配_v49'
B36=B/'B_REAL财报162共享接入_v36'
ALLOWED={D49/'delivery_manifest.json',D49/'adapter.py',D49/'input_code_evidence.json',
         D51/'delivery_manifest.json',D51/'adapter.py',B36/'bridge.py',B36/'public_metadata_checkpoint/index.json',
         B/'B_财报162输出单位边界_v43/unit_mapping.json'}
PUBLIC_COPY=set()
READS=Counter()
READ_BYTES=0
CAP=29<<20
CHECKS=[]

def hook(event,args):
    global READ_BYTES
    if event!='open' or not isinstance(args[0],(str,bytes,os.PathLike)):
        return
    p=Path(os.fsdecode(args[0])).resolve()
    if not p.is_relative_to(PROJECT) or p.is_relative_to(PROJECT/'.venv-qlib') or p.is_relative_to(H):
        return
    if p not in ALLOWED or (p.suffix not in ('.py','.json') and p not in PUBLIC_COPY):
        raise ValueError(f'D58_NONPUBLIC_OPEN:{p}')
    size=p.stat().st_size
    if READ_BYTES+size>CAP:
        raise ValueError('D58_PUBLIC_TEST_CONTROL_LIMIT')
    READS[str(p)]+=1
    READ_BYTES+=size

def load_frozen():
    sys.addaudithook(hook)
    raw=(D51/'delivery_manifest.json').read_bytes()
    assert hashlib.sha256(raw).hexdigest()=='6be28f7cbae737c796087a6bcba12cb466a47199b9739b1861878679f7517f98'
    evidence=json.loads((D49/'input_code_evidence.json').read_bytes())
    ALLOWED.update(Path(p) for p in evidence['control_pins'])
    ALLOWED.update(Path(p['path']) for p in evidence['B36_public_verified'])
    public_cache=json.loads((B36/'public_metadata_checkpoint/index.json').read_bytes())
    PUBLIC_COPY.update(Path(p['local_path']) for p in public_cache
                       if Path(p['original_path']) in ALLOWED and Path(p['original_path']).suffix in ('.py','.json'))
    ALLOWED.update(PUBLIC_COPY)
    p=D51/'adapter.py'
    data=p.read_bytes()
    ref=next(r for r in json.loads(raw)['files'] if r['path']==str(p))
    assert (len(data),hashlib.sha256(data).hexdigest())==(ref['bytes'],ref['sha256'])
    original=SourceFileLoader.get_code
    def source_only(loader,name):
        src=Path(loader.path).resolve()
        if src.is_relative_to(PROJECT) and not src.is_relative_to(PROJECT/'.venv-qlib'):
            return compile(src.read_bytes(),str(src),'exec')
        return original(loader,name)
    SourceFileLoader.get_code=source_only
    try:
        s=importlib.util.spec_from_file_location('_d58_frozen_d51',p)
        module=importlib.util.module_from_spec(s)
        sys.modules[s.name]=module
        exec(compile(data,str(p),'exec'),module.__dict__)
        return module
    finally:
        SourceFileLoader.get_code=original

def ck(label,test):
    assert test,label
    CHECKS.append(label)

def dt(day):
    return datetime.fromisoformat(day+'T21:00:00+00:00')

def fixture():
    original=Decimal('12978364235617823.000000000000000001')
    s=('SHARADAR:101','SHARADAR:220')
    clock_days=('2020-01-30','2020-11-06','2020-11-12','2021-01-07','2021-01-11','2021-04-27')
    clocks=tuple(dt(day) for day in clock_days)
    days=tuple(t.date() for t in clocks)
    facts=[]; quality=[]; timing=[]; evidence=[]
    rows=[
       (1,101,s[0],'ARY','2019-FY','2019-12-31','2020-01-29',0,original,Decimal(10),0,Decimal(8),0),
       (2,101,s[0],'ARY','2019-FY','2019-12-31','2020-11-05',1,Decimal(210),None,5,None,1),
       (3,101,s[0],'ARY','2019-FY','2019-12-31','2021-01-06',3,Decimal(300),Decimal(12),0,Decimal(9),0),
       (4,220,s[0],'ARY','2019-FY','2019-12-31','2021-01-06',3,Decimal(999),Decimal(99),0,Decimal(99),0),
       (5,101,s[0],'ARQ','2020-Q4','2021-03-27','2021-04-26',5,Decimal(360),Decimal(15),0,Decimal(10),0),
       (7,101,s[0],'ARY','2019-FY','2019-12-31','2021-01-08',4,Decimal(700),Decimal(14),0,Decimal(11),0),
       (8,101,s[0],'ARY','2019-FY','2019-12-31','2021-01-09',4,Decimal(800),Decimal(17),0,Decimal(12),0),
       (9,101,s[0],'ARY','2019-FY','2019-12-31','2021-02-03',None,Decimal(950),Decimal(15),0,Decimal(10),0)]
    for ordinal,raw,target,dim,fp,rp,filing,ci,av,cv,pc,mv,pm in rows:
        day=date.fromisoformat(filing)
        facts.append({n.ORD:ordinal,'ticker':'SYNTH','dimension':dim,'date':day,'public_date':day,
           'reportperiod':date.fromisoformat(rp),'fiscalperiod':fp,'history_use_restriction':0,
           'revision_state':'AR','row_issue_mask':0,'native_security_id':raw,
           'native_key_state':'EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME',
           'assets':av,'cor':cv,'cashneq':mv})
        flags={k:0 for key in ('ticker','dimension','date','reportperiod','fiscalperiod','assets','cor','cashneq')
               for k in (key,'domain__'+key)}
        quality.append(dict(flags,**{n.ORD:ordinal,'cor':pc,'cashneq':pm}))
        timing.append({n.ORD:ordinal,'actual_published_at':None,'actual_available_at':None,
           'availability_model_status':n.ASOF_MODEL if ci is not None else 'NO_MODEL',
           'research_assumed_available_at':clocks[ci] if ci is not None else None})
        evidence.append({n.ORD:ordinal,'source_key_context_equal':True,'decoded_native_id':f'SHARADAR:{raw}',
            'candidate_native_states':[dict(requested_native_id=target,relation_state=n.DIRECT if raw==101 else 'HELD_DECODED_NATIVE_DIFFERS',
                  current_snapshot_ticker_match=raw==101,snapshot_currency='USD',snapshot_cik_candidate='FIXTURE_ONLY')]})
    def native(rows):
        out=pa.Table.from_pylist(rows)
        return out.cast(pa.schema([(c.name,pa.decimal256(76,18) if c.name in ('assets','cor','cashneq') else c.type)
                                  for c in out.schema]))
    return native(facts),pa.Table.from_pylist(quality),pa.Table.from_pylist(timing),evidence,(days,clocks)

def main():
    print(f"D58 ARTIFICIAL START {os.getpid()}",flush=True)
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    d51=load_frozen()
    selector=d51.select_with_clearance
    ck('D51 frozen selector and exact162 source inventory reused',
       d51.base._visible_cell is selector and len(d51.base.SOURCES)==162)
    opts=fixture()
    idx,diag=n.bind_tables(*opts,origin='ARTIFICIAL')
    rp=date(2019,12,31)
    k=('SHARADAR:101','ARY',rp)
    rr=idx[k]
    fieldunit=dict(normalized_unit='currency',consumer_scale_power10=0,currency_basis=n.DECIMAL_BASIS)
    def read(f,when,exact=(),scope=(),unit=fieldunit):
        return n.visible_field(rr,f,unit,dt(when),selector,exact,scope)
    ck('direct precise Decimal and prior anchor no later revision',read('assets','2020-03-01')['value']
       ==Decimal('12978364235617823.000000000000000001'))
    ck('scope fixture remains artificial and native shape is not a REAL override',
       all(r['origin']=='ARTIFICIAL' and not r['entity_boundary']['historical_currency_claim'] for r in diag))
    ck('cross-native row retained as diagnostic but never bound',len(diag)==8 and
       next(x for x in diag if x['ordinal']==4)['state']=='HELD_DECODED_NATIVE_DIFFERS_OR_UNRESOLVED'
       and 4 not in {r['ordinal'] for r in rr})
    ck('latest bad field retained no older fallback',read('cor','2020-11-08')['state']=='REJECTED_QUALITY'
       and read('cor','2020-11-08')['version_ordinals']==[2])
    ck('independent same-report assets remain usable',read('assets','2020-11-08')['value']==Decimal(210))
    ck('explicit source NULL distinguished from absent required field',
       read('cashneq','2020-11-08')['state']=='SOURCE_MISSING' and read('revenue','2020-11-08')['state']=='CACHE_GAP')
    ck('zero scale exact integer and local unit mismatch',read('assets','2020-11-08',unit=dict(fieldunit,consumer_scale_power10=False))['reason']=='LATEST_FILING'
       and read('assets','2020-11-08',unit=dict(fieldunit,consumer_scale_power10=False))['state']=='REJECTED_QUALITY')
    note=dict(report_field_key=k+('assets',),locator='ARTIFICIAL:NOTICE1',available_at=dt('2020-11-12').isoformat(),
              resolution_locator='D57:3:assets')
    ck('D51 active exact notice until later named correction',read('assets','2020-11-13',[note])['state']=='REJECTED_NONRELIANCE')
    corrected=read('assets','2021-01-07',[note])
    ck('named verified correction exactly at allowed score clock',corrected['value']==Decimal(300) and
       corrected['reason']=='LATEST_FILING_AFTER_VERIFIED_NOTICE_CLEARANCE' and corrected['version_ordinals']==[3])
    losing=dict(note,locator='ARTIFICIAL:NOTICE2',resolution_locator='D57:7:assets')
    denied=read('assets','2021-01-12',[losing])
    ck('D51 a named later-clock correction that loses filing order still holds',denied['state']=='REJECTED_NONRELIANCE'
       and denied['reason']=='NOTICE_CLEARANCE_CANDIDATE_NOT_SELECTED_AT_OWN_CLOCK'
       and sorted(denied['version_ordinals'])==[7,8])
    generic=dict(native_id=k[0],filing_day=date(2020,11,11),available_at=dt('2020-11-12').isoformat(),locator='ARTIFICIAL:NOTICE3')
    ck('unknown notice scope only holds prior dependent selected filing',
       read('assets','2020-11-13',scope=[generic])['reason']=='DEPENDENT_NONRELIANCE_SCOPE_REVIEW'
       and read('assets','2021-01-07',scope=[generic])['value']==Decimal(300))
    ck('unrelated notice and future notice do not block',read('assets','2020-11-08',scope=[generic])['value']==Decimal(210)
       and read('assets','2020-11-13',scope=[dict(generic,native_id='SHARADAR:999')])['value']==Decimal(210))
    ck('unclocked possible latest cannot revive earlier value',read('assets','2021-02-04')['reason']=='UNRESOLVED_NATIVE_REPORT_CONTEXT_OR_CLOCK')
    ck('actual published and available remain NULL',
       corrected['actual_published_at'] is None and corrected['actual_available_at'] is None)
    ck('noncalendar fiscal quarter label retained',(k[0],'ARQ',date(2021,3,27)) in idx and
       idx[k[0],'ARQ',date(2021,3,27)][0]['fact']['fiscalperiod']=='2020-Q4')
    ck('decimal-to-frozen-kernel token bridges exact precision',d51.base.D31.number(str(read('assets','2020-03-01')['value']))
       ==Fraction(12978364235617823000000000000000001,10**18))
    try:
        n.bind_tables(opts[0],opts[1].slice(1),*opts[2:],origin='ARTIFICIAL')
    except ValueError as exc:
        ck('ordinal drift raises before use','ORDINAL_MISMATCH' in str(exc))
    else:
        raise AssertionError('ordinal drift accepted')
    out=dict(status='PASS_ARTIFICIAL_NATIVE_SHAPE_SELECTION_ONLY',pid=os.getpid(),checks=CHECKS,
       input_rows=8,d51_version=d51.VERSION,project_control_bytes=READ_BYTES,read_paths=READS,
       rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,thread_counts=[pa.cpu_count(),pa.io_thread_count()],
       real_data_pages_read=0,formula_runs_even_artificial=0)
    (H/'public_test_result.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({k:v for k,v in out.items() if k!='read_paths'},ensure_ascii=False),flush=True)

if __name__=='__main__':
    main()
