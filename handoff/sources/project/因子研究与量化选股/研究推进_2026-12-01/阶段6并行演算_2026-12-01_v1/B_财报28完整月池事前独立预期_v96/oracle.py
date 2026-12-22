"""Independent annual fiscal formulas and as-of selection for the B96 receipt."""
import ast
import gzip
import json
import os
import re
from bisect import bisect_right
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from enum import Enum
from fractions import Fraction as F
from pathlib import Path
from zoneinfo import ZoneInfo

import numpy as np

from prepare import HERE, BASE, ORD, dump, pin, plan_and_pins, require, rss, sha

B60 = HERE.parent/'B_财报162四锚点独立真实预期_v60/independent_expectations.py'
B60_SHA = 'ffaf2799845031b9254fe3624ae98d485c00f155658738233473cca2a0c01f19'
DIRECT = 'DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY'
BOUND = 'BOUND_CANDIDATE_CLOCKED'
MODEL = 'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION'
KNOWN = 'VALID'
NULL = 'SOURCE_MISSING'
GAP = 'ABSENT_CALENDAR_MODEL_MONTH'
FILL_FIELDS = {
    'OperProfRDLagAT': ('rnd','revenue','cor','sgna','assets'),
    'depr': ('depamor','ppnenet'), 'pchdepr': ('ppnenet',),
    'pchquick': ('assetsc','inventory','liabilitiesc'),
}
PANEL = {'currat','pchcurrat','depr','pchdepr','pchquick'}
ASSET = 'AssetGrowth'

def month_helpers():
    data = B60.read_bytes()
    require(sha(data)==B60_SHA, 'B60_INDEPENDENT_CODE_PIN')
    # Load only these pure definitions. No prior data, main, or top-level imports.
    names = {'mo','monthtext','by_month'}
    funcs = [node for node in ast.parse(data).body
             if isinstance(node,ast.FunctionDef) and node.name in names]
    require({f.name for f in funcs} == names, 'B60_PURE_HELPERS')
    env = {'need': require}
    exec(compile(ast.Module(body=funcs,type_ignores=[]),str(B60),'exec'),env)
    return tuple(env[k] for k in ('mo','monthtext','by_month'))

month, monthtext, by_month = month_helpers()

def as_date(text):
    try:
        return date.fromisoformat(text)
    except (TypeError,ValueError):
        return None

def instant(value):
    if value is None:
        return None
    out = datetime.fromisoformat(value)
    require(out.tzinfo is not None, 'EXPLICIT_TIMEZONE_REQUIRED')
    return out

def iso(obj):
    return None if obj is None else obj.isoformat()

class Reference:
    def __init__(self, data):
        self.days = [date.fromisoformat(d) for d,_ in data['calendar']]
        self.closes = [instant(t) for _,t in data['calendar']]
        require(self.days == sorted(set(self.days)) and len(self.days)>0 and
                all(t.date()==d for d,t in zip(self.days,self.closes,strict=True)), 'REFERENCE_CLOCK_AXIS')
        self.notices = defaultdict(list)
        for n in data['notices']:
            f = n['source_fields']
            filing = as_date(f['filing_date'])
            self.notices[n['snapshot_notice_native_id']].append(
                (f'D55:NOTICE:{n["source_csv_record_number"]}',filing,self.following(filing)))

    def following(self, day):
        i = bisect_right(self.days,day) if day else len(self.days)
        return self.closes[i] if i<len(self.days) else None

    def anchor(self, m):
        value = self.following(date(m//12,m%12+1,1))
        require(value is not None, 'UNPROVED_MODEL_CARRY_CLOCK')
        return value

@dataclass(frozen=True)
class Vintage:
    f: dict
    q: dict
    e: dict
    filing: date | None
    clock: datetime | None
    currency: str | None
    state: str
    plausible: tuple
    linked: bool

    @property
    def ordinal(self):
        return self.f[ORD]

def plausible_periods(f, e):
    dim, rp = f['dimension'], as_date(f['reportperiod'])
    out = {rp} if dim == 'ARY' and rp else set()
    key = e['source_key_locator']
    r = as_date(key['k3'])
    if not e['source_key_context_equal'] and key['k1']=='ARY' and r:
        out.add(r)
    return tuple(sorted(out))

def bind(record, targets, reference):
    f,q,e = (record[k] for k in ('fact','quality','evidence'))
    require(type(f[ORD]) is int and f[ORD] >= 0 and f[ORD] == q[ORD] == e[ORD], 'PREPARED_ORDINAL')
    decoded = f['native_security_id']
    identity = f'SHARADAR:{decoded}' if type(decoded) is int and decoded>0 else None
    require(identity == e['decoded_native_id'], 'TYPED_NATIVE_IDENTITY')
    if e['source_key_context_equal']:
        require(tuple(f[x] for x in BASE[:4]) ==
                tuple(e['source_key_locator'][f'k{i}'] for i in range(4)), 'TYPED_SOURCE_LEXEME')
    claims = {r['requested_native_id']:r for r in e['candidate_native_states']}
    if identity in targets and identity not in claims:
        claims[identity] = dict(relation_state='HELD_NATIVE_REPORT_ENTITY_SCOPE',current_snapshot_ticker_match=False,
                                snapshot_currency=None)
    filing, report = as_date(f['date']), as_date(f['reportperiod'])
    at = instant(e['research_assumed_available_at'])
    clock = (at if filing and f['date']==f['public_date'] and q['date']==q['domain__date']==0
             and e['availability_model_status']==MODEL and at==reference.following(filing) else None)
    valid_keys = (report and filing and report<=filing and f['date']==f['public_date']
                  and f['revision_state']=='AR' and f['history_use_restriction']==0
                  and type(f['row_issue_mask']) is int and f['row_issue_mask'] & 768 == 0
                  and all(q[k]==q['domain__'+k]==0 for k in BASE)
                  and re.fullmatch(r'\d{4}-FY',f['fiscalperiod'] or '') is not None)
    keys = plausible_periods(f,e)
    for target in targets & set(claims):
        claim = claims[target]
        currency = claim['snapshot_currency']
        linked = identity==target or (identity is None and len(claims)==1
                                     and claim['current_snapshot_ticker_match'] is True)
        if not e['source_key_context_equal']:
            state = 'HELD_FACT_AND_KEY_LEXEME_CONFLICT'
        elif target!=identity:
            state = 'HELD_DECODED_NATIVE_DIFFERS_OR_UNRESOLVED'
        elif (claim['relation_state']!=DIRECT or not claim['current_snapshot_ticker_match']
              or f['native_key_state']!='EXACT_NATIVE_SNAPSHOT_NOT_ISSUER_ME'):
            state = 'HELD_NATIVE_REPORT_ENTITY_SCOPE'
        elif not currency or re.fullmatch(r'[A-Z]{3}',currency) is None:
            state = 'HELD_SNAPSHOT_CURRENCY_UNBOUND'
        else:
            state = BOUND if clock and valid_keys and f['dimension']=='ARY' else 'HELD_REPORT_CONTEXT_OR_CLOCK'
        yield target, Vintage(f,q,e,filing,clock,currency,state,keys,linked)

@dataclass(frozen=True)
class Field:
    value: F | None
    state: str
    leaves: tuple
    causes: tuple = ()

def quality(row, field):
    q, val = row.q, row.f[field]
    code, domain = q[field], q['domain__'+field]
    if type(code) is not int or type(domain) is not int or code<0 or domain<0:
        return 'HELD_UNKNOWN',None,'UNPROVED_PARSE_OR_DOMAIN'
    if domain or code>=4:
        return 'REJECTED_QUALITY',None,'FIELD_PARSE_OR_DOMAIN_REJECTION'
    if code in (1,2,3):
        return (NULL,None,'EXPLICIT_SOURCE_NULL') if val is None else ('HELD_UNKNOWN',None,'NULL_TOKEN_HAS_VALUE')
    if val is None:
        return 'HELD_UNKNOWN',None,'VALID_FIELD_LACKS_FINITE_DECIMAL'
    d = Decimal(val)
    return (KNOWN,F(d),'DECIMAL256_SOURCE_VALUE') if d.is_finite() else ('HELD_UNKNOWN',None,'NONFINITE_DECIMAL')

def version(row, field):
    f,q = row.f,row.q
    return dict(ordinal=row.ordinal, raw_source_row_group=f['source_row_group'],
                raw_source_row_offset=f['source_row_offset'], source_key_locator=row.e['source_key_locator'],
                filing_day=iso(row.filing), modeled_version_clock=iso(row.clock),
                decoded_native_id=row.e['decoded_native_id'], snapshot_currency=row.currency,
                binding_state=row.state, parse=q[field], domain=q['domain__'+field],
                revision_state=f['revision_state'], history_use_restriction=f['history_use_restriction'])

def chosen(rows, field, rp, score, references, sid):
    visible = [r for r in rows if r.clock is not None and r.clock<=score]
    uncertain = [r for r in rows if r.clock is None and (r.filing is None or r.filing<=score.date())]
    last = max((r.filing for r in visible),default=None)
    latest = sorted((r for r in visible if r.filing==last), key=lambda r:str(r.ordinal))
    state, value, why = 'CACHE_GAP',None,'NO_VISIBLE_NATIVE_FIELD_VINTAGE'
    if len(latest)>1:
        state, why = 'HELD_UNKNOWN','AMBIGUOUS_LATEST_FILING'
    elif latest:
        r = latest[0]
        state,value,why = quality(r,field) if r.state==BOUND else ('HELD_UNKNOWN',None,r.state)
    clock = max((r.clock for r in latest),default=None)
    evidence = latest
    notices = []
    relevant = references.notices[sid]
    if uncertain:
        state,value,why = 'HELD_UNKNOWN',None,'UNRESOLVED_NATIVE_REPORT_CONTEXT_OR_CLOCK'
        evidence = sorted((*latest,*uncertain),key=lambda x:x.ordinal)
    elif value is not None:
        known = [(name, at) for name,day,at in relevant if at and at<=score and last<day]
        if known:
            state,value,why = 'HELD_UNKNOWN',None,'DEPENDENT_NONRELIANCE_SCOPE_REVIEW'
            clock = max(clock,*(t for _,t in known))
            notices = sorted(name for name,_ in known)
    cut = score.astimezone(ZoneInfo('America/New_York')).date()
    unknown_notices = [name for name,day,at in relevant if at is None and
                       (day is None or day<cut and any(r.filing is None or r.filing<day for r in evidence))]
    if evidence and unknown_notices:
        state,value,why,clock = 'HELD_UNKNOWN',None,'UNRESOLVED_NONRELIANCE_NOTICE_CLOCK',None
        notices = sorted(set(notices+unknown_notices))
    leaf = dict(reportperiod=rp.isoformat(),dimension='ARY',field=field,state=state,selection_reason=why,
                source_ordinals=[r.ordinal for r in evidence],selected_filing_day=iso(last) if
                    not uncertain and len(latest)==1 else None,
                native_assumed_available_at=iso(clock),model_anchor_next_session_close=iso(references.anchor(month(rp)+6)),
                actual_published_at=None,actual_available_at=None,notice_locators=notices,
                used_versions=[version(r,field) for r in evidence])
    return Field(value,state,(leaf,))

def catalog(vintages, fields, score, reference, sid):
    relevant = [r for r in vintages if r.linked and (r.clock<=score if r.clock else
                                                            r.filing is None or r.filing<=score.date())]
    unlocated = [r.ordinal for r in relevant if r.state!=BOUND and not r.plausible]
    if unlocated:
        return {},'NATIVE_REPORT_AXIS_UNPROVED',sorted(set(unlocated))
    groups = defaultdict(list)
    for r in relevant:
        for rp in r.plausible:
            groups[rp].append(r)
    if not groups:
        reason = ('NATIVE_REPORT_IDENTITY_OR_CONTEXT_NOT_PROVED'
                  if any(r.state!=BOUND and (r.clock is None or r.clock<=score) for r in vintages)
                  else 'NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED')
        return {},reason,[]
    reports = {}
    seen_months=set()
    for rp, rows in sorted(groups.items()):
        require(len(rows)==len({r.ordinal for r in rows}),'DUPLICATE_VERSION_IN_REPORT')
        m = month(rp)
        if m in seen_months:
            return {},'CONFLICT_MULTIPLE_NATIVE_REPORTS_IN_FISCAL_MONTH',[]
        seen_months.add(m)
        labels = {r.f['fiscalperiod'] for r in rows if r.state==BOUND}
        if len(labels)>1:
            return {},'CONFLICT_VISIBLE_FISCAL_PERIOD_LABELS',[]
        if not labels:
            labels = {r.f['fiscalperiod'] for r in rows}
            if len(labels)!=1 or not next(iter(labels)):
                return {},'NATIVE_REPORT_AXIS_UNBOUND',[]
        reports[('ARY',rp)] = {k:chosen(rows,k,rp,score,reference,sid) for k in fields}
    if len({r.currency for r in relevant if r.state==BOUND})>1:
        return {},'NATIVE_SNAPSHOT_CURRENCY_CONFLICT',[]
    return by_month(reports,'ARY'),None,[]

def month_grid(reports, since):
    grid = {}
    for m, record in sorted(reports.items()):
        for t in range(m+6,min(m+18,since+1)):
            grid.setdefault(t,record)
    return grid

class InputIssue(Exception):
    pass

def carried(grid, field, use_barriers):
    out, last, barrier = {},None,()
    for m, record in sorted(grid.items()):
        cell = record[field]
        if cell.state==KNOWN:
            last,barrier = cell,()
        elif cell.state!=NULL:
            last,barrier = None,cell.leaves
        elif barrier and use_barriers:
            cell = Field(None,'REJECTED_FFILL_HISTORY_BARRIER',cell.leaves+barrier)
        elif last and cell.leaves[0]['reportperiod']!=last.leaves[0]['reportperiod']:
            cell = Field(last.value,KNOWN,cell.leaves+last.leaves,('SOURCE_CAUSAL_FIELD_CARRY',))
        out[m]=cell
    return out

class Evaluation:
    def __init__(self, grid, name, target, filled=None, decision_month=None):
        self.grid,self.name,self.target = grid,name,target
        self.decision_month = target if decision_month is None else decision_month
        self.filled = ({f:carried(grid,f,name in PANEL) for f in FILL_FIELDS.get(name,())}
                       if filled is None else filled)
        self.leaves,self.branches = [],[]

    def get(self, field, lag=0, explicit_zero=False):
        key = self.target-lag
        if key not in self.grid:
            self.branches.append(f'CALENDAR_MODEL_GAP:{monthtext(key)}')
            if self.name in PANEL:
                return None
            raise InputIssue(GAP+'_'+str(lag))
        cell = self.filled[field][key] if field in self.filled else self.grid[key][field]
        self.leaves.extend(dict(leaf,requested_field=field,requested_calendar_lag=self.decision_month-key,
                                requested_month=monthtext(key)) for leaf in cell.leaves)
        self.branches.extend(cell.causes)
        if cell.state == KNOWN:
            return cell.value
        if cell.state == NULL:
            if explicit_zero:
                self.branches.append('EXPLICIT_FIELD_NULL_TO_ZERO:'+field)
                return F(0)
            if self.name in PANEL:
                return None
        raise InputIssue(cell.state+':'+field)

    def at(self, month):
        return Evaluation(self.grid,self.name,month,self.filled,self.decision_month)

def ratio(n,d,zero_is_null=False,tolerance=F(0)):
    if abs(d)<=tolerance:
        raise InputIssue('SOURCE_EXPLICIT_DENOMINATOR_NULL' if zero_is_null else 'HELD_UNBOUND_SOURCE_ZERO_DIVISION')
    return n/d

def growth(now,old,**policy):
    return ratio(now-old,old,**policy)

def annual(name, read):
    v=read.get
    if name=='GPlag':
        return ratio(v('revenue')-v('cor'),v('assets',12))
    if name=='OPLeverage':
        return ratio(v('cor')+v('sgna',explicit_zero=True),v('assets'))
    if name=='OperProfRDLagAT':
        return ratio(v('revenue')-v('cor')-v('sgna')+v('rnd',explicit_zero=True),v('assets',12),True)
    if name=='CapTurnover':
        return ratio(v('revenue',12),v('assets',24))
    denominators={'salecash':'cashneq','saleinv':'inventory','salerec':'receivables'}
    if name in denominators:
        return ratio(v('revenue'),v(denominators[name]))
    if name=='sgr':
        return ratio(v('revenue'),v('revenue',12),True)-1
    if name=='quick':
        return ratio(v('assetsc')-v('inventory'),v('liabilitiesc'))
    if name in {'ChInv','DelCOA','DelLTI','DelSTI'}:
        assets=(v('assets')+v('assets',12))/2
        if name=='DelCOA':
            delta=(v('assetsc')-v('cashneq'))-(v('assetsc',12)-v('cashneq',12))
        else:
            field={'ChInv':'inventory','DelLTI':'investmentsnc','DelSTI':'investmentsc'}[name]
            delta=v(field)-v(field,12)
        return ratio(delta,assets)
    if name=='rd_sale':
        x=ratio(v('rnd',12),v('revenue',12))
        if x==0:
            raise InputIssue('SOURCE_POSTFILTER_ZERO_NULL')
        return x
    if name=='SurpriseRD':
        current,prior=(np.float64(float(v('rnd',lag))) for lag in (0,12))
        def amount(f,lag):
            try:
                return np.float64(float(v(f,lag)))
            except InputIssue as err:
                if str(err).startswith(NULL+':'):
                    return np.float64(np.nan)
                raise
        sales,assets,old_assets=amount('revenue',0),amount('assets',0),amount('assets',12)
        with np.errstate(divide='ignore',invalid='ignore',over='ignore'):
            intensity=current/assets
            outcome=(current/sales>0 and intensity>0 and current/prior>np.float64(1.05)
                     and intensity/(prior/old_assets)>np.float64(1.05))
        return F(int(bool(outcome)))
    if name=='ChNCOA':
        def ncoa(lag):
            return v('assets',lag)-v('assetsc',lag)-v('investmentsnc',lag,explicit_zero=True)
        return ratio(ncoa(0)-ncoa(12),v('assets',12))
    if name=='pchsaleinv':
        a=ratio(v('revenue'),v('inventory'),True)
        b=ratio(v('revenue',12),v('inventory',12),True)
        return growth(a,b,zero_is_null=True)
    if name=='pchgm_pchsale':
        return growth(v('revenue')-v('cor'),v('revenue',12)-v('cor',12))-growth(v('revenue'),v('revenue',12))
    a,b,zero_is_null,threshold={
        'GrSaleToGrInv':('revenue','inventory',True,F(0)),
        'GrSaleToGrReceivables':('revenue','receivables',False,F(0)),
        'GrSaleToGrOverhead':('revenue','sgna',True,F(0)),
        'GrGMToGrSales':('gross','revenue',True,F(1,10**12)),
    }[name]
    def amount(f,lag=0):
        return v('revenue',lag)-v('cor',lag) if f=='gross' else v(f,lag)
    def change(f,mean):
        first=amount(f,12)
        baseline=(first+amount(f,24))/2 if mean else first
        return growth(amount(f),baseline,zero_is_null=zero_is_null,tolerance=threshold)
    try:
        return change(a,True)-change(b,True)
    except InputIssue as err:
        if not str(err).startswith((GAP,NULL,'SOURCE_NOT_AVAILABLE','SOURCE_EXPLICIT_DENOMINATOR_NULL')):
            raise
        read.branches.append('FALLBACK_12M:'+str(err))
        return change(a,False)-change(b,False)



class Nonfinite(Enum):
    INDETERMINATE = 'NAN'
    UNBOUNDED = 'INFINITY'

def ieee_divide(a,b):
    nan,inf=Nonfinite.INDETERMINATE,Nonfinite.UNBOUNDED
    if a is None or b is None:
        return None
    if nan in (a,b) or a==b==inf:
        return nan
    if b==inf:
        return F(0)
    if a==inf:
        return inf
    if b==0:
        return nan if a==0 else inf
    return a/b

def ieee_subtract(a,b):
    nan,inf=Nonfinite.INDETERMINATE,Nonfinite.UNBOUNDED
    if a is None or b is None:
        return None
    if nan in (a,b) or a==b==inf:
        return nan
    return inf if inf in (a,b) else a-b

def quick_change(ctx):
    """Explicit 12-month lookup followed by simultaneous source NULL passes."""
    def level(m):
        sub=ctx.at(m)
        try:
            den=sub.get('liabilitiesc') or F(0)
            value=((sub.get('assetsc') or F(0))-(sub.get('inventory') or F(0)))/den if den else None
        except InputIssue as err:
            return None,sub.leaves,sub.branches,str(err)
        return value,sub.leaves,sub.branches,None

    def normalized(m):
        a,left,lbranches,error=level(m)
        if error or a is None:
            return a,left,lbranches,error
        b,right,rbranches,error=level(m-12)
        return ((a-b)/b if not error and b else None,left+right,lbranches+rbranches,error)

    signals={m:normalized(m) for m in ctx.grid}
    for pass_no in range(1,11):
        updates={}
        new_zeros=0
        for m,(x,leaves,branches,error) in signals.items():
            if error or x is not None:
                continue
            old,prior,steps,prior_error=signals.get(m-12,(None,[],['CALENDAR_SIGNAL_GAP'],None))
            if prior_error:
                err='REJECTED_SIGNAL_HISTORY:'+prior_error
                updates[m]=(None,leaves+prior,branches+steps,err)
            elif old is None:
                updates[m]=(F(0),leaves+prior,branches+steps+[f'BOTH_SIGNAL_NULL_PASS_{pass_no}'],None)
                new_zeros+=1
            else:
                updates[m]=(None,leaves+prior,branches+steps+['PRIOR_SIGNAL_PRESENT'],None)
        signals.update(updates)
        if not new_zeros:
            break
    value,leaves,steps,error=signals[ctx.target]
    ctx.leaves.extend(leaves)
    ctx.branches.extend(steps)
    if error:
        raise InputIssue(error)
    return value

def panel(name, ctx):
    if ctx.target not in ctx.grid:
        raise InputIssue('MISSING_CURRENT_AUTHOR_MODEL_MONTH')
    v=ctx.get
    def current(lag):
        act=v('assetsc',lag)
        if act is None:
            items=[v(k,lag) for k in ('cashneq','receivables','inventory')]
            act=None if None in items else sum(items,F(0))
        liability=v('liabilitiesc',lag)
        if liability is None:
            liability=v('payables',lag)
        value=ieee_divide(act,liability)
        return None if value==Nonfinite.INDETERMINATE else value
    if name=='currat':
        value=current(0)
    elif name=='pchcurrat':
        a,b=current(0),current(12)
        value=ieee_divide(ieee_subtract(a,b),b)
        if value is None:
            ctx.branches.append('SOURCE_COMPUTED_NULL_TO_ZERO_ONLY')
            return F(0)
    elif name=='depr':
        ppne=v('ppnenet')
        if ppne==0:
            raise InputIssue('SOURCE_EXPLICIT_PPENT_ZERO_NULL')
        dep=v('depamor')
        if ppne is None and dep==0:
            return F(0)
        if ppne is None and dep is not None:
            raise InputIssue('HELD_UNBOUND_PPENT_0_001_AMOUNT_UNIT')
        value=ieee_divide(dep,ppne)
    elif name=='pchdepr':
        a=ieee_divide(v('depamor'),v('ppnenet'))
        b=ieee_divide(v('depamor',12),v('ppnenet',12))
        value=ieee_divide(ieee_subtract(a,b),b)
    else:
        value=quick_change(ctx)
    if value is None:
        raise InputIssue('SOURCE_DEFINED_NULL')
    if isinstance(value,Nonfinite):
        raise InputIssue('HELD_SOURCE_NONFINITE_'+value.value)
    return value

def asset(reports, target, leaves):
    selected=[max((m for m in reports if 6<=t-m<=17),default=None) for t in (target,target-12)]
    vals=[reports[m]['assets'] if m is not None else Field(None,'SOURCE_NO_ACTIVE_AUTHOR_MODEL_REPORT',())
          for m in selected]
    for v in vals:
        leaves.extend(v.leaves)
    states=[v.state for v in vals]
    if states!=[KNOWN,KNOWN]:
        raise InputIssue('|'.join(states))
    return growth(vals[0].value,vals[1].value,zero_is_null=True)

def evaluate(name, reports, grid, target, signal):
    ctx=Evaluation(grid,name,target)
    value=None
    try:
        if name==ASSET:
            value=asset(reports,target,ctx.leaves)
        elif name in PANEL:
            value=panel(name,ctx)
        else:
            value=annual(name,ctx)
        state, reason='FINITE','INDEPENDENT_LITERAL_VALUE'
    except InputIssue as err:
        reason=str(err)
        if name==ASSET and '|' in reason:
            source_null=all(x.startswith(('SOURCE_',KNOWN)) for x in reason.split('|'))
        else:
            source_null=reason.startswith(('SOURCE_','MISSING_CURRENT_',GAP))
        state='SOURCE_NULL' if source_null else 'HELD'
    if state=='SOURCE_NULL' and ('SOURCE_NO_ACTIVE_AUTHOR_MODEL_REPORT' in reason or not ctx.leaves):
        state,reason='HELD','NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED:'+reason
    clocks=[instant(r[k]) for r in ctx.leaves for k in
            ('native_assumed_available_at','model_anchor_next_session_close') if r.get(k)]
    knowledge=max(clocks,default=None)
    if knowledge is not None and knowledge>signal:
        state,reason,value='HELD','REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL',None
    require((state=='FINITE') == isinstance(value,F), 'INDEPENDENT_EXACT_RATIONAL')
    return dict(state=state,reason=reason,raw_exact=str(value) if value is not None else None,
                raw_numerator=str(value.numerator) if value is not None else None,
                raw_denominator=str(value.denominator) if value is not None else None,
                used=ctx.leaves,operator_branches=ctx.branches,latest_input_available_at=iso(knowledge))

def packet_data(spec):
    from io import BytesIO
    raw=Path(spec['path']).read_bytes()
    require(len(raw)==spec['bytes'] and sha(raw)==spec['sha256'],'PRIVATE_CHECKPOINT_PIN')
    if spec['path'].endswith('.gz'):
        with gzip.GzipFile(fileobj=BytesIO(raw)) as stream:
            return [json.loads(line) for line in stream]
    return json.loads(raw)

def emit():
    authority,plan,sample,targets,pins=plan_and_pins()
    frozen=json.loads((HERE/'CODE_READY.json').read_bytes())
    require(all(pin(p['path'])==p for p in frozen['code_pins']), 'ORACLE_CODE_PIN')
    cp=HERE/'actual_prepared/INPUT_CHECKPOINT.json'
    checkpoint=json.loads(cp.read_bytes())
    require(checkpoint['origin']=='REAL' and checkpoint['unique_prepared_objects']==len(pins)
            and checkpoint['encoded_bytes']==authority['prepared_encoded_cap']
            and checkpoint['original_source_reads']==checkpoint['production_result_opens']==0,
            'INCOMPLETE_INPUT_CHECKPOINT')
    records=packet_data(checkpoint['sample_rows'])
    require(len(records)==checkpoint['selected_report_rows'] and
            len({r['fact'][ORD] for r in records})==len(records),'CHECKPOINT_ORDINAL_CENSUS')
    reference=Reference(packet_data(checkpoint['reference']))
    score=instant(sample['signal_at'])
    require(reference.following(date.fromisoformat('2020-12-31')).isoformat()=='2021-01-04T21:00:00+00:00',
            'FIXED_XNAS_SCORE_MODEL')
    grouped=defaultdict(list)
    for record in records:
        for sid,row in bind(record,targets,reference):
            grouped[sid].append(row)
    fields=plan['numeric_fields']
    target=month(date(2020,12,31))
    cards={r['source_id']:r for r in plan['operator_cards']}
    by_state=Counter()
    by_source=defaultdict(Counter)
    lineage={}
    expected=HERE/'expected_rows.ndjson.gz'
    temporary=expected.with_suffix('.incomplete')
    keys=set()
    print(f'EXPECTED_STARTED pid={os.getpid()} fixed_keys=504',flush=True)
    with gzip.open(temporary,'xt',encoding='utf-8',compresslevel=5) as out:
        for sid in sorted(targets,key=lambda s:int(s.partition(':')[2])):
            periods,issue,ordinals=catalog(grouped[sid],fields,score,reference,sid)
            grid=month_grid(periods,target)
            lineage[sid]=dict(candidate_count=len(grouped[sid]),bound=sum(r.state==BOUND for r in grouped[sid]),
                              candidate_states=dict(Counter(r.state for r in grouped[sid])),
                              ordinals=[r.ordinal for r in grouped[sid]], issue=issue, issue_ordinals=ordinals,
                              reports={monthtext(m):{f:next(iter(cell.leaves)) for f,cell in record.items()}
                                       for m,record in periods.items()})
            for source in sample['all_28_sources']:
                name=source.split(':')[-1]
                card=cards[source]
                common=dict(source_id=source,security_id=sid,period_id=sample['period'],
                            signal_available_at=sample['signal_at'],raw_kind='rational_exact',
                            origin='REAL',unit_basis=card['output_unit'],source_version=card['source_version'],
                            project_version=card['project_version'],parameters=card['source_parameters'],
                            actual_published_at=None,actual_available_at=None,score=None)
                if issue:
                    result=dict(state='HELD',reason=issue,raw_exact=None,raw_numerator=None,raw_denominator=None,
                                used=[],operator_branches=[],latest_input_available_at=None,issue_ordinals=ordinals)
                else:
                    result=evaluate(name,periods,grid,target,score)
                key=(source, sid,sample['period'])
                require(key not in keys,'DUPLICATE_EXPECTED_KEY')
                keys.add(key)
                out.write(json.dumps(common|result,ensure_ascii=False,separators=(',',':'))+'\n')
                by_state[result['state']]+=1
                by_source[source][result['state']]+=1
            require(rss()<=authority['rss_cap'],'EXPECTED_RSS_CAP')
    require(keys=={(s,n,sample['period']) for s in sample['all_28_sources'] for n in targets}
            and len(keys)==504,'EXACT_EXPECTED_KEYS')
    temporary.rename(expected)
    selection=HERE/'sample_selection_lineage.json.gz'
    with gzip.open(selection,'xt',encoding='utf8',compresslevel=5) as f:
        json.dump(lineage,f,ensure_ascii=False,separators=(',',':'))
    stored=packet_data(pin(expected))
    require(len(stored)==504 and {(r['source_id'],r['security_id'],r['period_id']) for r in stored}==keys
            and Counter(r['state'] for r in stored)==by_state,'INDEPENDENT_EXPECTED_READBACK')
    size=sum(p.stat().st_size for p in HERE.rglob('*') if p.is_file())
    require(size < authority['output_cap'],'WHOLE_OUTPUT_CAP')
    result=dict(status='EXPECTED_READY',code_ready=pin(HERE/'CODE_READY.json'),input_checkpoint=pin(cp),
                expected_rows=pin(expected),sample_lineage=pin(selection),root_release_sha256=frozen['authority_sha256'],
                prespecification=authority['sample'],producer_result_opens=0,original_source_reads=0,
                actual_keys=len(keys),sorted_key_sha256=sha(json.dumps(sorted(keys),separators=(',',':')).encode()),
                case_count=len(targets),source_count=len(cards),state_counts=by_state,by_source=by_source,
                exact_comparison='Fraction equality; SurpriseRD uses the registered IEEE64 predicates with exact binary output',
                scope='PREDECLARED_SAMPLE_ONLY; ARY; incomplete catalog and unproved strict PIT; no effectiveness',
                native_pid=os.getpid(),rss_peak_bytes=rss(),total_before_readiness_bytes=size)
    dump(HERE/'EXPECTED_READY.json',result)
    print(f'EXPECTED_COMPLETE pid={os.getpid()} keys={len(keys)} {dict(by_state)} rss={rss()}',flush=True)

if __name__=='__main__':
    import sys
    require(sys.argv[1:]==['--emit'],'USAGE: oracle.py --emit')
    emit()

