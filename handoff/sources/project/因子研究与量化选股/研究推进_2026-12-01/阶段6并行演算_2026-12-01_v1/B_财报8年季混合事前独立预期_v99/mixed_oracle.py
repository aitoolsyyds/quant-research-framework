"""B99 local preproduction oracle. Runs only on the frozen 18×8 sample."""
import ast
import gzip
import hashlib
import io
import json
import os
import re
import shutil
import sys
import time
from collections import Counter, defaultdict
from dataclasses import replace
from datetime import date, timedelta
from fractions import Fraction as F
from itertools import pairwise
from pathlib import Path
from types import FunctionType, ModuleType

import pyarrow as pa

HERE = Path(__file__).resolve().parent
NUM = HERE.parent
CTL = NUM.parent.parent/'中控/新中控接手_2026-12-01'
AUTH = CTL/'B99财报8年季混合144键独立预期准备放行_v1.json'
AUTH_SHA = 'ee3507b1240811f51d2b446b4cf1e057842d0c72c73fe2598f38de3b629453ac'
D94 = NUM/'D_财报8年季混合完整月池准备_v94'
B96 = NUM/'B_财报28完整月池事前独立预期_v96'
OLD = {
    'prepare': '3a0d20a735cda2123bd3ae9817a2828d3381fdd417542658671eb35b096dd784',
    'oracle': '2305b658a93a79d424b76e50d5b1cd4818444d22b47a3eb93b08de1b80ac07c1',
}
NUMERIC = ('assets','cor','revenue','rnd','sgna','taxexp')
QUAL = ('ARY','ARQ')
FILL = {'GPlag_q':('revenue','cor','assets'),'rd_sale_q':('rnd','revenue')}

def require(ok, reason):
    if not ok:
        raise ValueError(reason)

def sha(raw):
    return hashlib.sha256(raw).hexdigest()

def pin(path):
    raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=sha(raw))

def read(p):
    path=Path(p['path'])
    require(path.resolve()==path, 'EXACT_CANONICAL_CONTROL_PATH')
    raw=path.read_bytes()
    require((len(raw),sha(raw))==(p['bytes'],p['sha256']),'PIN:'+path.name)
    return raw

def previous(name):
    path=B96/(name+'.py')
    buf=path.read_bytes()
    require(sha(buf)==OLD[name],'B96_INDEPENDENT_PIN:'+name)
    mod=ModuleType(name)
    mod.__file__=str(path)
    sys.modules[name]=mod
    exec(compile(buf,str(path),'exec'),vars(mod))
    return mod,buf

P,PRAW=previous('prepare')
O,ORAW=previous('oracle')
Field=O.Field
ORD=P.ORD
MODEL=O.MODEL
BOUND=O.BOUND
VALID=O.KNOWN
NULL=O.NULL
month,monthtext,instant,iso=(O.month,O.monthtext,O.instant,O.iso)

def adapt_function(raw, original, replacements, globals_):
    """Reuse a pinned independent function with only the declared domain edits."""
    name=original.__name__
    source=raw.decode()
    node,=[f for f in ast.parse(raw).body if isinstance(f,ast.FunctionDef) and f.name==name]
    text=ast.get_source_segment(source,node)
    for old,new in replacements:
        require(text.count(old)==1,'INDEPENDENT_ADAPTER_SURFACE:'+name)
        text=text.replace(old,new)
    env=dict(original.__globals__)|globals_
    exec(compile(text,original.__code__.co_filename+':B99_DIMENSION_ADAPTER','exec'),env)
    return env[name]

picks=adapt_function(PRAW,P.picks,[
    ("        if state == 'PRESERVED_ARQ':\n            continue\n",""),
    ("'PRESERVED_ARY','PRESERVED_KEY_CONFLICT'","'PRESERVED_ARY','PRESERVED_ARQ','PRESERVED_KEY_CONFLICT'"),
],{})
extract=FunctionType(P.extract_part.__code__,vars(P)|{'picks':picks},'extract_part')

def plausible(f,e):
    dim=f['dimension']
    rp=O.as_date(f['reportperiod'])
    keys={(dim,rp)} if dim in QUAL and rp is not None else set()
    loc=e['source_key_locator']
    r=O.as_date(loc['k3'])
    if not e['source_key_context_equal'] and loc['k1'] in QUAL and r is not None:
        keys.add((loc['k1'],r))
    return tuple(sorted(keys))

bind=adapt_function(ORAW,O.bind,[
    ("re.fullmatch(r'\d{4}-FY',f['fiscalperiod'] or '')",
     "re.fullmatch({'ARY':r'\d{4}-FY','ARQ':r'\d{4}-Q[1-4]'}.get(f['dimension'],r'(?!)'),f['fiscalperiod'] or '')"),
    ("f['dimension']=='ARY'","f['dimension'] in ('ARY','ARQ')"),
],{'plausible_periods':plausible})
select_field=adapt_function(ORAW,O.chosen,[
    ("rows, field, rp, score, references, sid","rows, field, dim, rp, score, references, sid"),
    ("dimension='ARY'","dimension=dim"),
    ("iso(references.anchor(month(rp)+6))","None"),
],{})

def controls():
    raw=AUTH.read_bytes()
    require(sha(raw)==AUTH_SHA,'PREPRODUCTION_RELEASE')
    auth=json.loads(raw)
    require(auth['status']=='B99_MIXED8_PRESPECIFIED144_INDEPENDENT_EXPECTATIONS_RELEASED'
            and auth['output_directory']==str(HERE)
            and auth['original_source_reads'] is auth['production_result_opens'] is False,'EXACT_B99_SCOPE')
    plan,sample,manifest=(json.loads(read(auth[x])) for x in ('execution_plan','sample','producer_manifest'))
    old=json.loads(read(sample['native_selection_basis']))
    targets={f'SHARADAR:{sid}' for sid in sample['native_ids']}
    require(sample['native_ids']==old['sample_native_ids'] and len(targets)==18
            and targets<=set(plan['targets']) and sample['sources']==plan['sources']
            and len(set(sample['sources']))==8 and sample['required_keys']==144
            and sample['no_null_or_held_replacement'] is True and sample['effects'] is False,
            'PRESPECIFIED_18x8_KEYS')
    require(plan['period']==sample['period']=='202012' and
            plan['decision_at']==sample['signal_at']=='2021-01-04T21:00:01+00:00'
            and plan['key_component']=='raw_exact' and tuple(plan['numeric_fields'])==NUMERIC,
            'EXACT_QUALIFICATION_AND_FIELDS')
    parts=plan['prepared_reads']['parts']
    ranges=sorted(p['physical_ordinal_range'] for p in parts)
    require(len(parts)==len({p['part_id'] for p in parts})==177
            and all(a<=b for a,b in ranges) and all(a[1]<b[0] for a,b in pairwise(ranges))
            and all(set(p['files'])==set(P.ROLES) for p in parts),'PREPARED_AXIS')
    pins=[plan['reference_snapshot'],*(p['files'][r] for p in parts for r in P.ROLES)]
    require(len(pins)==len({p['path'] for p in pins})==auth['prepared_objects']==709
            and sum(p['bytes'] for p in pins)==auth['prepared_bytes_cap']==350760923,'EXACT_SCOPE_READSET')
    members=manifest['members']
    windows_pin=members['source_windows.json']
    windows=json.loads(read(windows_pin))
    cards={r['source_id']:r for r in plan['operator_cards']}
    require(set(cards)==set(sample['sources'])=={r['source_id'] for r in windows['source_windows']} and
            all(c['dimensions']==list(QUAL) and c['strict_four_quarters'] is False for c in cards.values()) and
            windows['quarter']['substitute_from_ART_MR_TTM_FOUR_QUARTER_AVERAGE'] is False,
            'EXACT_QUARTER_NATIVE_ROLES')
    return auth,plan,sample,targets,pins,cards,windows,windows_pin

def frozen_controls():
    state=controls()
    _,_,sample,_,pins,*_=state
    ready=json.loads((HERE/'CODE_READY.json').read_bytes())
    require(ready['authority_sha256']==AUTH_SHA and ready['readset']==pins and ready['sample']==sample
            and all(pin(Path(p['path']))==p for p in ready['code_pins']), 'PREPRODUCTION_CONTROL_DRIFT')
    return state

def stage():
    auth,plan,sample,targets,pins,*_=frozen_controls()
    require(shutil.disk_usage(HERE).free>=auth['reserve_bytes']+auth['output_cap'],'DISK_RESERVE')
    pa.set_cpu_count(2)
    pa.set_io_thread_count(2)
    out=HERE/'actual_prepared'
    out.mkdir()
    start=time.monotonic()
    rows=out/'mixed_selected_rows.ndjson.gz'
    ref=out/'mixed_reference.json'
    ledger=out/'prepared_read_ledger.ndjson'
    selection=Counter()
    print(f'INPUT_STARTED pid={os.getpid()} unique_expected={len(pins)} bytes_cap={auth["prepared_bytes_cap"]}',flush=True)
    with ledger.open('x',encoding='utf-8') as log:
        r=P.Reader(pins,auth['prepared_bytes_cap'],log)
        reference=json.loads(gzip.decompress(r.read(pins[0],'reference_snapshot')))
        require(reference['origin']=='REFERENCE_SNAPSHOT_ONLY' and reference['qualification_asserted'] is False and
                reference['report_catalog_complete'] is False,'PINNED_REFERENCE_SCOPE_ONLY')
        notices=[n for n in reference['notices']['selected'] if n['snapshot_notice_native_id'] in targets]
        P.dump(ref,dict(calendar=reference['calendar'],notices=notices))
        del reference
        with gzip.open(rows,'xt',encoding='utf-8',compresslevel=5) as dest:
            for i,part in enumerate(plan['prepared_reads']['parts'],1):
                for fact,q,e in extract(r,part,NUMERIC,targets):
                    dest.write(json.dumps(dict(fact=fact,quality=q,evidence=e),default=str,
                                          ensure_ascii=False,separators=(',',':'))+'\n')
                    selection[e['selection_state']]+=1
                require(P.rss() <= auth['rss_cap'] and rows.stat().st_size<auth['output_cap']//2,'PREPARE_RESOURCE_CAP')
                if i%50==0:
                    print(f'INPUT_PROGRESS {i}/177 encoded={r.total} selected={sum(selection.values())}',flush=True)
        require(len(r.opened)==len(pins) and r.total==auth['prepared_bytes_cap'],'COMPLETE_READSET')
    P.dump(out/'INPUT_CHECKPOINT.json',dict(origin='REAL',rows=pin(rows),reference=pin(ref),ledger=pin(ledger),
               objects=len(r.opened),encoded_bytes=r.total,projected_arrow_bytes_cumulative=r.decode_bytes,
               rows_by_preserved_dimension_and_state=selection,sample_notice_count=len(notices),
               pid=os.getpid(),peak_rss_bytes=P.rss(),seconds=time.monotonic()-start,
               original_source_opens=0,production_result_opens=0,threads=2))
    print(f'INPUT_COMPLETE pid={os.getpid()} selected={dict(selection)} objects={len(r.opened)} bytes={r.total} rss={P.rss()}',flush=True)



def report_index(vintages, fields, score, reference, sid, qonly):
    diagnostics=[v for v in vintages if not qonly or
                 (v.f['dimension'],v.e['source_key_locator']['k1'])!=('ARY','ARY')]
    possible=[v for v in diagnostics if v.linked and
              (v.clock<=score if v.clock else v.filing is None or v.filing<=score.date())]
    unknown=[v.ordinal for v in possible if v.state!=BOUND and not v.plausible]
    if unknown:
        return {},'NATIVE_REPORT_AXIS_UNPROVED',sorted(set(unknown))
    groups=defaultdict(list)
    for v in possible:
        for dim,rp in v.plausible:
            if dim=='ARQ' or not qonly:
                groups[dim,rp].append(v)
    if not groups:
        why='NATIVE_REPORT_IDENTITY_OR_CONTEXT_NOT_PROVED' if any(
             v.state!=BOUND and (v.clock is None or v.clock<=score) for v in diagnostics
        ) else 'NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED'
        return {},why,[]
    reports={}
    axis=set()
    for (dim,rp),rows in sorted(groups.items()):
        require(len(rows)==len({v.ordinal for v in rows}),'UNIQUE_NATIVE_REPORT_VINTAGE')
        m=month(rp)
        if (dim,m) in axis:
            return {},'CONFLICT_MULTIPLE_NATIVE_REPORTS_IN_FISCAL_MONTH',[]
        axis.add((dim,m))
        usable=[v for v in rows if v.state==BOUND]
        labels={v.f['fiscalperiod'] for v in usable}
        if len(labels)>1:
            return {},'CONFLICT_VISIBLE_FISCAL_PERIOD_LABELS',[]
        if not labels:
            labels={v.f['fiscalperiod'] for v in rows}
            if len(labels)!=1 or not next(iter(labels)):
                return {},'NATIVE_REPORT_AXIS_UNBOUND',[]
        reports[dim,rp]=dict(fields={f:select_field(rows,f,dim,rp,score,reference,sid) for f in fields},
                             membership_clock=min((v.clock for v in usable),default=None),
                             ordinals=sorted(v.ordinal for v in rows))
    if len({v.currency for v in diagnostics if v.state==BOUND and v.clock<=score})>1:
        return {},'NATIVE_SNAPSHOT_CURRENCY_CONFLICT',[]
    return reports,None,[]

def carry_dates(report, filing):
    if filing is None:
        return range(report+3,report+9),None
    delta=month(filing)-report
    if delta>6:
        return range(0),None
    start=report+max(3,delta)
    return range(start,start+3),start

def projected(reports, dimension, fields, target, sid, reference):
    grid={}
    for (dim,rp),item in reports.items():
        if dim!=dimension:
            continue
        start_month=month(rp)
        for f in fields:
            cell=item['fields'][f]
            filing=O.as_date(cell.leaves[0]['selected_filing_day'])
            if dim=='ARY':
                anchor=start_month+6
                interval=range(anchor,anchor+12)
            else:
                interval,anchor=carry_dates(start_month,filing)
            if anchor is not None:
                at=iso(reference.anchor(anchor))
                cell=replace(cell,leaves=tuple(dict(k,model_anchor_next_session_close=at) for k in cell.leaves))
            elif interval:
                leaf=dict(dimension=dim,field=f,reportperiod=rp.isoformat(),state='HELD_UNKNOWN_ARQ_PROXY_CARRY',
                          locator=f'UNKNOWN_ARQ_FIELD_CARRY:{sid}:{rp.isoformat()}:{f}',
                          source_ordinals=[],notice_locators=[],native_assumed_available_at=None,
                          possible_carry_month_bounds=[monthtext(interval.start),monthtext(interval.stop-1)],
                          model_anchor_next_session_close=None,actual_available_at=None,actual_published_at=None)
                cell=Field(None,leaf['state'],(leaf,))
            for m in interval:
                if m<=target:
                    grid.setdefault(m,{}).setdefault(f,cell)
    for m,row in grid.items():
        for f in fields:
            if f not in row:
                leaf=dict(dimension=dimension,field=f,reportperiod=None,state='CACHE_GAP',
                          source_ordinals=[],notice_locators=[],native_assumed_available_at=None,
                          model_anchor_next_session_close=None,actual_available_at=None,actual_published_at=None,
                          locator=f'FIELD_CARRY_GAP:{sid}:{dimension}:{monthtext(m)}:{f}')
                row[f]=Field(None,'CACHE_GAP',(leaf,))
    return grid

class Mixed:
    def __init__(self,name,reports,fields,target,sid,reference):
        self.target=target
        self.reports=reports
        self.reference=reference
        self.quarter=projected(reports,'ARQ',fields,target,sid,reference)
        self.annual=projected(reports,'ARY',fields,target,sid,reference) if name=='ChTax' else {}
        self.filled={f:O.carried(self.quarter,f,True) for f in FILL.get(name,())}
        self.used=[]
        self.steps=[]
        self.calendar_gap=False

    def read(self,field,lag=0,dimension='ARQ',explicit_zero=False):
        m=self.target-lag
        grid=self.quarter if dimension=='ARQ' else self.annual
        if m not in grid:
            self.calendar_gap=True
            self.steps.append(f'DECLARED_{dimension}_CALENDAR_MODEL_GAP_NULL:{lag}')
            return F(0) if explicit_zero else None
        value=self.filled[field][m] if dimension=='ARQ' and field in self.filled else grid[m][field]
        self.used.extend(dict(ref,requested_field=field,requested_dimension=dimension,
                              requested_calendar_lag=lag) for ref in value.leaves)
        self.steps.extend(value.causes)
        if value.state==VALID:
            return value.value
        if value.state==NULL:
            if explicit_zero:
                self.steps.append('SOURCE_EXPLICIT_NULL_ZERO_'+field)
                return F(0)
            return None
        raise O.InputIssue(f'{value.state}:{dimension}:{field}')

    def annual_membership(self):
        dates=[rp for dim,rp in self.reports if dim=='ARY' and 6<=self.target-month(rp)<=17]
        if not dates or self.target not in self.annual:
            raise O.InputIssue('MISSING_CURRENT_ANNUAL_INNER_JOIN_MODEL_ROW')
        rp=max(dates)
        item=self.reports['ARY',rp]
        clock=item['membership_clock']
        if clock is None:
            raise O.InputIssue('HELD_UNPROVED_CURRENT_ARY_REPORT_MEMBERSHIP_CLOCK')
        self.used.append(dict(dimension='ARY',field=None,reportperiod=rp.isoformat(),state='MEMBERSHIP_ONLY',
            requested_field='ROW_MEMBERSHIP_ONLY',requested_dimension='ARY',requested_calendar_lag=0,
            source_ordinals=item['ordinals'],native_assumed_available_at=iso(clock),
            model_anchor_next_session_close=iso(self.reference.anchor(month(rp)+6)),
            actual_available_at=None,actual_published_at=None,notice_locators=[]))
        self.steps.append('CURRENT_ARY_ROW_MEMBERSHIP_REQUIRED')

def div(a,b,zero_null=False,nan_drop=False):
    if a is None or b is None:
        raise O.InputIssue('SOURCE_DEFINED_NULL')
    if b==0:
        if nan_drop and a==0:
            raise O.InputIssue('SOURCE_NAN_DROPPED_BY_PANDAS_EXPORT')
        if not zero_null:
            raise O.InputIssue('HELD_UNBOUND_SOURCE_NONFINITE_ZERO_DEN')
    return O.ratio(a,b,zero_is_null=zero_null)

def combine(*amounts):
    return None if None in amounts else sum(amounts,F(0))

def negative(value):
    return None if value is None else -value

def arithmetic(name,ctx):
    v=ctx.read
    if name not in ('GPlag_q','rd_sale_q') and ctx.target not in ctx.quarter:
        raise O.InputIssue('MISSING_CURRENT_Q_INNER_JOIN_MODEL_ROW')
    if name=='GPlag_q':
        lag=v('assets',3)
        if lag in (None,0):
            raise O.InputIssue('SOURCE_EXPLICIT_L3_ASSETS_NULL_OR_ZERO')
        return div(combine(v('revenue'),negative(v('cor'))),lag)
    if name=='OPLeverage_q':
        return div(combine(v('sgna',explicit_zero=True),v('cor')),v('assets'),nan_drop=True)
    if name=='OperProfRDLagAT_q':
        profit=combine(v('revenue'),negative(v('cor')),negative(v('sgna')),v('rnd',explicit_zero=True))
        return div(profit,v('assets',3))
    if name=='CapTurnover_q':
        return div(v('revenue'),v('assets',3),nan_drop=True)
    if name=='sgr_q':
        return div(v('revenue'),v('revenue',12),zero_null=True)-1
    if name=='AssetGrowth_q':
        current,old=v('assets'),v('assets',12)
        return div(combine(current,negative(old)),old)
    if name=='rd_sale_q':
        r=div(v('rnd',12),v('revenue',12),nan_drop=True)
        if r==0:
            raise O.InputIssue('SOURCE_POSTFILTER_ZERO_NULL')
        return r
    require(name=='ChTax','EXACT_SOURCE_SET')
    ctx.annual_membership()
    delta=combine(v('taxexp'),negative(v('taxexp',12)))
    return div(delta,v('assets',12,'ARY'))

def answer(name,reports,fields,target,sid,score,reference,issue=None,ordinals=()):
    value=None
    leaves,steps=[],[]
    if issue:
        state,reason='HELD',issue
    else:
        ctx=Mixed(name,reports,fields,target,sid,reference)
        leaves,steps=ctx.used,ctx.steps
        try:
            value=arithmetic(name,ctx)
            state,reason='FINITE','INDEPENDENT_LITERAL'
        except O.InputIssue as err:
            reason=str(err)
            state='SOURCE_NULL' if reason.startswith(('SOURCE_','MISSING_CURRENT_')) else 'HELD'
        if state=='SOURCE_NULL' and (not leaves or ctx.calendar_gap):
            state,reason='HELD','NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED:'+reason
    at=max((instant(ref[k]) for ref in leaves for k in ('native_assumed_available_at',
            'model_anchor_next_session_close') if ref.get(k)),default=None)
    if at is not None and at>score:
        state,reason,value='HELD','REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL',None
    require((state=='FINITE')==isinstance(value,F),'EXACT_FRACTION_OR_EXPLICIT_NO_VALUE')
    return dict(raw_exact=str(value) if value is not None else None,
                raw_numerator=str(value.numerator) if value is not None else None,
                raw_denominator=str(value.denominator) if value is not None else None,
                state=state,reason=reason,issue_ordinals=list(ordinals),
                used=leaves,branches=steps,latest_input_available_at=iso(at))

def emit():
    auth,plan,sample,targets,pins,cards,*_=frozen_controls()
    checkpoint=HERE/'actual_prepared/INPUT_CHECKPOINT.json'
    cp=json.loads(checkpoint.read_bytes())
    require(cp['origin']=='REAL' and cp['objects']==len(pins) and cp['encoded_bytes']==auth['prepared_bytes_cap']
            and cp['original_source_opens']==cp['production_result_opens']==0,'CHECKPOINT_SCOPE')
    records=O.packet_data(cp['rows'])
    require(len(records)==sum(cp['rows_by_preserved_dimension_and_state'].values())==
            len({r['fact'][ORD] for r in records}),'CHECKPOINT_ORDINAL_CENSUS')
    ref=O.Reference(O.packet_data(cp['reference']))
    score=instant(sample['signal_at'])
    target=month(date(2020,12,31))
    require(ref.following(date(2020,12,31))+timedelta(seconds=1)==score,'MONTH_END_ELIGIBLE_DECISION_CLOCK')
    rows_by_native=defaultdict(list)
    for r in records:
        for sid,v in bind(r,targets,ref):
            rows_by_native[sid].append(v)
    file=HERE/'expected_rows.ndjson.gz'
    selection=HERE/'sample_selection_lineage.json.gz'
    seen=set()
    by_state=Counter()
    by_source=defaultdict(Counter)
    lineage={}
    print(f'EXPECTED_STARTED pid={os.getpid()} requested=144',flush=True)
    with gzip.open(file,'xt',encoding='utf-8',compresslevel=5) as content:
        for sid in sorted(targets,key=lambda s:int(s.partition(':')[2])):
            base=rows_by_native[sid]
            domains={q:report_index(base,NUMERIC,score,ref,sid,q) for q in (True,False)}
            lin=dict(candidate_states=dict(Counter(r.state for r in base)),candidates=len(base))
            for q,(reports,issue,ordinals) in domains.items():
                lin['ARQ' if q else 'ARY_AND_ARQ']=dict(issue=issue,issue_ordinals=ordinals,
                    reports={f'{dim}:{rp.isoformat()}':dict(membership_clock=iso(row['membership_clock']),
                     version_ordinals=row['ordinals'],field_selection={f:c.leaves[0] for f,c in row['fields'].items()})
                            for (dim,rp),row in reports.items()})
            lineage[sid]=lin
            for s in sample['sources']:
                card=cards[s]
                name=s.split(':')[-1]
                reports,issue,ordinals=domains[name!='ChTax']
                result=answer(name,reports,card['effective_numeric_fields'],target,sid,score,ref,issue,ordinals)
                key=(sid,s,sample['period'],plan['key_component'])
                require(key not in seen,'DUPLICATE_EXPECTATION')
                seen.add(key)
                row=dict(zip(plan['key_schema'],key,strict=True))|dict(
                    origin='REAL',signal_available_at=sample['signal_at'],actual_available_at=None,
                    actual_published_at=None,score=None,raw_kind='rational_exact',
                    source_version=card['source_version'],project_version=card['project_version'],
                    unit_basis=card['output_unit'],parameters=card['source_parameters'])|result
                content.write(json.dumps(row,ensure_ascii=False,separators=(',',':'))+'\n')
                by_state[row['state']]+=1
                by_source[s][row['state']]+=1
    require(seen=={(sid,s,sample['period'],'raw_exact') for sid in targets for s in sample['sources']}
            and len(seen)==144,'PRESPECIFIED_ALL_KEYS')
    with gzip.open(selection,'xt',encoding='utf-8',compresslevel=5) as f:
        json.dump(lineage,f,ensure_ascii=False,separators=(',',':'))
    outpin=pin(file)
    back=O.packet_data(outpin)
    require(len(back)==144 and {tuple(r[x] for x in plan['key_schema']) for r in back}==seen and
            Counter(r['state'] for r in back)==by_state and
            all(F(r['raw_exact'])==F(int(r['raw_numerator']),int(r['raw_denominator']))
                for r in back if r['state']=='FINITE'),'EXACT_EXPECTATION_READBACK')
    size=sum(f.stat().st_size for f in HERE.rglob('*') if f.is_file())
    require(size<auth['output_cap']-65536 and P.rss()<=auth['rss_cap'],'FINAL_RESOURCE_LIMIT')
    P.dump(HERE/'EXPECTED_READY.json',dict(status='EXPECTED_READY',period=sample['period'],
           signal_at=sample['signal_at'],actual_keys=len(back),case_count=len(targets),source_count=len(cards),
           sorted_key_sha256=sha(json.dumps(sorted(seen),separators=(',',':')).encode()),
           expected_rows=outpin,sample_lineage=pin(selection),code_ready=pin(HERE/'CODE_READY.json'),
           input_checkpoint=pin(checkpoint),authority_sha256=AUTH_SHA,prespecification=auth['sample'],
           state_counts=by_state,by_source=by_source,raw_type='Fraction exact',original_source_opens=0,
           production_result_opens=0,effects=False,peak_rss_bytes=P.rss(),native_pid=os.getpid(),
           snapshot_limit='Native identity and currency snapshot; AR next-session clock is a model; no strict PIT claim'))
    print(f'EXPECTED_COMPLETE pid={os.getpid()} keys={len(back)} states={dict(by_state)} rss={P.rss()}',flush=True)



def public():
    auth,plan,sample,targets,pins,cards,windows,windows_pin=controls()
    checks=[]
    def check(name, condition):
        require(condition,'PUBLIC_FIXTURE:'+name)
        checks.append(name)
    pinned={r['path']:r for c in cards.values() for k in ('formula_operator_pin','formula_context_pin')
            if (r:=c[k]) is not None}
    pinned.update((p['path'],p) for c in windows['source_windows'] if (p:=c['original_source']) is not None)
    for p in pinned.values():
        read(p)
    check('exact_two_public_components_and_eight_public_sources',len(pinned)==10)
    check('exact_paid_prepared_object_budget',sum(p['bytes'] for p in pins)==350760923 and len(pins)==709)
    check('strict_no_TTM_current_or_lag',
          all(x['dimension'] in QUAL for c in windows['source_windows'] for x in c['required_inputs']))
    require(windows['quarter']['start']=='max(report_month + 3, selected_field_filing_month)'
            and windows['quarter']['carry_months']==3 and windows['quarter']['maximum_months_report_to_filing']==6,
            'FROZEN_QUARTER_CLOCK_DEFINITION')
    start=date(2017,1,1)
    span=[start+timedelta(days=i) for i in range(1650)]
    ref=O.Reference(dict(calendar=[(x.isoformat(),x.isoformat()+'T21:00:00+00:00') for x in span],notices=[]))
    t=month(date(2020,12,31))
    score=instant(sample['signal_at'])
    sid='SHARADAR:987654321'
    ordinal=0
    def rec(dim,rp,fd,**amounts):
        nonlocal ordinal
        ordinal+=1
        m,filing=rp.isoformat(),fd.isoformat()
        fields={}
        for f in NUMERIC:
            v=amounts[f]
            state=VALID if v is not None and v!='held' else NULL if v is None else 'HELD_UNKNOWN'
            leaf=dict(dimension=dim,field=f,reportperiod=m,selected_filing_day=filing,state=state,
                      native_assumed_available_at=iso(ref.following(fd)),model_anchor_next_session_close=None,
                      source_ordinals=[ordinal],notice_locators=[])
            fields[f]=Field(F(v) if state==VALID else None,state,(leaf,))
        return dict(fields=fields,membership_clock=ref.following(fd),ordinals=[ordinal])
    reports={
        ('ARQ',date(2019,9,30)):rec('ARQ',date(2019,9,30),date(2019,11,15),
            assets=104,revenue=75,rnd=3,sgna=10,cor=40,taxexp=4),
        ('ARQ',date(2020,6,30)):rec('ARQ',date(2020,6,30),date(2020,8,15),
            assets=100,revenue=77,rnd=4,sgna=17,cor=43,taxexp=6),
        ('ARQ',date(2020,9,30)):rec('ARQ',date(2020,9,30),date(2020,11,15),
            assets=130,revenue=90,rnd=6,sgna=20,cor=50,taxexp=9),
        ('ARY',date(2018,12,31)):rec('ARY',date(2018,12,31),date(2019,3,7),
            assets=200,revenue=300,rnd=3,sgna=100,cor=160,taxexp=20),
        ('ARY',date(2019,12,31)):rec('ARY',date(2019,12,31),date(2020,3,7),
            assets='held',revenue=310,rnd=4,sgna=100,cor=150,taxexp=25),
    }
    def calculate(name,source=reports,cutoff=score):
        card=cards['OSAP:2026.10:'+name]
        return answer(name,source,card['effective_numeric_fields'],t,sid,cutoff,ref)
    literals={'AssetGrowth_q':F(1,4),'CapTurnover_q':F(9,10),'ChTax':F(1,40),'GPlag_q':F(2,5),
              'OPLeverage_q':F(7,13),'OperProfRDLagAT_q':F(13,50),'rd_sale_q':F(1,25),'sgr_q':F(1,5)}
    for name,expected in literals.items():
        out=calculate(name)
        check('literal:'+name,out['state']=='FINITE' and F(out['raw_exact'])==expected)
    tax=calculate('ChTax')
    check('quarter_tax_annual_lag_assets_and_membership_only',
          [(r['requested_dimension'],r['requested_field'],r['requested_calendar_lag']) for r in tax['used']]==
          [('ARY','ROW_MEMBERSHIP_ONLY',0),('ARQ','taxexp',0),('ARQ','taxexp',12),('ARY','assets',12)])
    check('ChTax_latest_is_max_of_native_and_model_clocks',
          tax['latest_input_available_at']=='2020-12-02T21:00:00+00:00')
    check('explicit_model_clock_not_ignored',
          calculate('ChTax',cutoff=instant('2020-12-02T20:59:59+00:00'))['state']=='HELD')
    qprev=('ARQ',date(2020,6,30))
    qcurrent=('ARQ',date(2020,9,30))
    annual_current=('ARY',date(2019,12,31))
    without_current={k:v for k,v in reports.items() if k!=qcurrent}
    check('left_join_rd_can_evaluate_on_lag_only',F(calculate('rd_sale_q',without_current)['raw_exact'])==F(1,25))
    check('current_missing_stays_held_on_inner_join_source',calculate('CapTurnover_q',without_current)['state']=='HELD')
    check('missing_current_annual_does_not_fall_back_to_quarter',
          calculate('ChTax',{k:v for k,v in reports.items() if k!=annual_current})['state']=='HELD')
    check('arriving_later_in_6m_controls_3m_carry',
          list(carry_dates(t-3,date(2021,3,9))[0])==[t+3,t+4,t+5])
    check('filing_later_than_6m_does_not_create_quarter',
          not carry_dates(t-3,date(2021,4,1))[0])
    unbound=reports|{annual_current:reports[annual_current]|{'membership_clock':None}}
    check('unbound_current_annual_membership_held',calculate('ChTax',unbound)['reason']==
          'HELD_UNPROVED_CURRENT_ARY_REPORT_MEMBERSHIP_CLOCK')
    den=reports[qprev]['fields']['assets']
    z=reports|{qprev:reports[qprev]|{'fields':reports[qprev]['fields']|{'assets':replace(den,value=F(0))}}}
    check('zero_lag_assets_GPlag_null_and_turnover_held',
          calculate('GPlag_q',z)['state']=='SOURCE_NULL' and calculate('CapTurnover_q',z)['state']=='HELD')

    # The typed extraction and native-clock fixtures explicitly exercise ARQ.
    k=dict(k0='TEST',k1='ARQ',k2='2020-11-15',k3='2020-09-30',part_id='P')
    fact=dict(ticker='TEST',dimension='ARQ',date=k['k2'],reportperiod=k['k3'],fiscalperiod='2020-Q3',
              public_date=k['k2'],native_security_id=int(sid.split(':')[1]),source_row_group=2,source_row_offset=4,
              revision_state='AR',history_use_restriction=0,row_issue_mask=0,assets='130',**{ORD:4})
    quality={q:0 for f in (*P.BASE,'assets') for q in (f,'domain__'+f)}|{ORD:4}
    e=dict(decoded_native_id=sid,source_key_context_equal=True,source_key_locator=k,
           report_origin='ARTIFICIAL_TYPED_PREPARED_ONLY',selection_state='PRESERVED_ARQ',
           qualification_asserted=False,report_catalog_complete=False,actual_available_at=None,
           actual_published_at=None,availability_model_status=MODEL,research_assumed_available_at=iso(ref.following(date(2020,11,15))),
           candidate_native_states=[dict(requested_native_id=sid,current_snapshot_ticker_match=True,
                                      snapshot_currency='USD',relation_state=O.DIRECT)],**{ORD:4})
    row=k|{ORD:4,'d90_selection_state':'PRESERVED_ARQ','source_key_context_equal':True}
    check('ARQ_is_retained_by_frozen_extraction_adapter',picks([row],[json.dumps(e).encode()],'P',{sid},'ARTIFICIAL')[0]==[0])
    fact['native_key_state']='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME'
    v=list(bind(dict(fact=fact,quality=quality,evidence=e),{sid},ref))[0][1]
    check('exact_ARQ_flows_version_and_clock_bind',
          v.state==BOUND and v.plausible==(('ARQ',date(2020,9,30)),)
          and v.clock==ref.following(date(2020,11,15)))
    early=instant('2020-11-16T20:59:59+00:00')
    check('ARQ_cannot_enter_early',report_index([v],['assets'],early,ref,sid,True)[0]=={})
    bad=list(bind(dict(fact=fact|{ORD:5,'native_key_state':'OTHER'},
                       quality=quality|{ORD:5},evidence=e|{ORD:5}),{sid},ref))[0][1]
    mixed,issue,_=report_index([v,bad],['assets'],score,ref,sid,True)
    liquid=mixed['ARQ',date(2020,9,30)]['fields']['assets']
    check('same_day_ambiguous_or_unknown_keeps_ordinals',issue is None and liquid.state=='HELD_UNKNOWN'
          and liquid.leaves[0]['source_ordinals']==[4,5])
    late=list(bind(dict(fact=fact|{ORD:6,'date':'2020-11-30','public_date':'2020-11-30','native_key_state':'OTHER'},
                       quality=quality|{ORD:6},evidence=e|{ORD:6,'source_key_locator':k|{'k2':'2020-11-30'},
                         'research_assumed_available_at':iso(ref.following(date(2020,11,30)))}),{sid},ref))[0][1]
    mixed,issue,_=report_index([v,late],['assets'],score,ref,sid,True)
    cell=mixed['ARQ',date(2020,9,30)]['fields']['assets']
    check('bad_late_version_blocks_the_old_amount',issue is None and cell.state=='HELD_UNKNOWN'
          and cell.leaves[0]['source_ordinals']==[6])
    raw_keys=sorted((sid,s,sample['period'],'raw_exact') for sid in targets for s in sample['sources'])
    coords=HERE/'prespecified_coordinates.json'
    public_out=HERE/'public_result.json'
    P.dump(coords,dict(authority_sha256=AUTH_SHA,keys=raw_keys,no_outcome_selection=True))
    P.dump(public_out,dict(status='PUBLIC_ARTIFICIAL_PASS',checks=checks,pid=os.getpid(),
                        formula_control_pins=list(pinned.values()),control_inputs={
                         'release':pin(AUTH),'formula_windows':windows_pin,'producer_plan':auth['execution_plan']},
                        origin='ARTIFICIAL',prior_real_outcome_opens=0,secret_body_opens=0,peak_rss_bytes=P.rss()))
    P.dump(HERE/'CODE_READY.json',dict(status='PUBLIC_ORACLE_AND_PRECISE_READSET_FROZEN',
          authority_sha256=AUTH_SHA,sample=sample,readset=pins,
          code_pins=[pin(HERE/'mixed_oracle.py'),*(pin(B96/(x+'.py')) for x in OLD)],
          source_spec=windows_pin,public_result=pin(public_out),coordinate_pin=pin(coords),
          source_opens=0,production_result_opens=0))
    print(f'PUBLIC_PASS pid={os.getpid()} checks={len(checks)} real_value_opens=0',flush=True)

if __name__=='__main__':
    actions={'--public':public,'--stage':stage,'--emit':emit}
    require(len(sys.argv)==2 and sys.argv[1] in actions,'USAGE: mixed_oracle.py --public | --stage | --emit')
    actions[sys.argv[1]]()

