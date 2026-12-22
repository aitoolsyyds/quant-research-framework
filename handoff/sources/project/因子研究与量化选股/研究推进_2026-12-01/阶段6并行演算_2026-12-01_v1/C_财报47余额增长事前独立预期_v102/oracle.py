"""Independent selection and exact balance formulas for C102. Reuses B96 selection principles and B60 calendar helpers."""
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

from calendar import monthrange

from prepare import HERE, BASE, ORD, dump, pin, plan_and_pins, require, rss, sha

B60 = HERE.parent/'B_财报162四锚点独立真实预期_v60/independent_expectations.py'
B60_SHA = 'ffaf2799845031b9254fe3624ae98d485c00f155658738233473cca2a0c01f19'
DIRECT = 'DIRECT_NATIVE_MATCH_SNAPSHOT_ENTITY_CURRENCY_ONLY'
BOUND = 'BOUND_CANDIDATE_CLOCKED'
MODEL = 'AR_FILING_DAY_STRICT_NEXT_NASDAQ_CLOSE_ASSUMPTION'
KNOWN = 'VALID'
NULL = 'SOURCE_MISSING'
GAP = 'ABSENT_CALENDAR_MODEL_MONTH'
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
        year, month_number = m//12,m%12+1
        value = self.following(date(year,month_number,monthrange(year,month_number)[1]))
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
    out = {(dim,rp)} if dim in ('ARY','ARQ') and rp else set()
    key = e['source_key_locator']
    r = as_date(key['k3'])
    if not e['source_key_context_equal'] and key['k1'] in ('ARY','ARQ') and r:
        out.add((key['k1'],r))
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
    dim = f['dimension']
    filing, report = as_date(f['date']), as_date(f['reportperiod'])
    at = instant(e['research_assumed_available_at'])
    clock = (at if filing and f['date']==f['public_date'] and q['date']==q['domain__date']==0
             and e['availability_model_status']==MODEL and at==reference.following(filing) else None)
    valid_keys = (report and filing and report<=filing and f['date']==f['public_date']
                  and f['revision_state']=='AR' and f['history_use_restriction']==0
                  and type(f['row_issue_mask']) is int and f['row_issue_mask'] & 768 == 0
                  and all(q[k]==q['domain__'+k]==0 for k in BASE)
                  and dim in ('ARY','ARQ') and re.fullmatch(r'\d{4}-FY' if dim=='ARY' else r'\d{4}-Q[1-4]',f['fiscalperiod'] or '') is not None)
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
            state = BOUND if clock and valid_keys else 'HELD_REPORT_CONTEXT_OR_CLOCK'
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

def chosen(rows, field, dim, rp, score, references, sid):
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
    leaf = dict(reportperiod=rp.isoformat(),dimension=dim,field=field,state=state,selection_reason=why,
                source_ordinals=[r.ordinal for r in evidence],selected_filing_day=iso(last) if
                    not uncertain and len(latest)==1 else None,
                native_assumed_available_at=iso(clock),model_anchor_next_session_close=None,
                actual_published_at=None,actual_available_at=None,notice_locators=notices,
                used_versions=[version(r,field) for r in evidence])
    return Field(value,state,(leaf,))



def catalog(vintages, score):
    grouped = defaultdict(list)
    admissible = [r for r in vintages if r.clock is not None and r.clock <= score]
    admissible += [r for r in vintages if r.clock is None and
                   (r.filing is None or r.filing <= score.date())]
    for r in admissible:
        if r.linked:
            for dim, rp in r.plausible:
                grouped[dim, rp].append(r)
    if not grouped:
        reason = ('NATIVE_REPORT_IDENTITY_OR_CONTEXT_NOT_PROVED'
                  if any(r.state != BOUND for r in admissible) else
                  'NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED')
        return {}, reason
    if len({r.currency for r in admissible if r.state == BOUND}) > 1:
        return {}, 'NATIVE_SNAPSHOT_CURRENCY_CONFLICT'
    axis = {'ARY': {}, 'ARQ': {}}
    for (dim, rp), rows in grouped.items():
        number = month(rp)
        if number in axis[dim]:
            return {}, 'CONFLICT_MULTIPLE_NATIVE_REPORTS_IN_FISCAL_MONTH'
        bound = [r for r in rows if r.state == BOUND]
        labels = {r.f['fiscalperiod'] for r in bound or rows}
        if len(labels) != 1 or not next(iter(labels)):
            return {}, 'CONFLICT_OR_UNBOUND_FISCAL_PERIOD_LABELS'
        require(len({r.ordinal for r in rows}) == len(rows), 'DUPLICATE_REPORT_VERSION')
        axis[dim][number] = (rp, rows)
    return axis, None


class Missing(Exception):
    def __init__(self, state, reason):
        self.state, self.reason = state, reason


SIMPLE = dict(at=('assets','at_x'), ap=('payables','raw'), ca=('assetsc','ca_x'),
              cash=('cashneq','raw'), cl=('liabilitiesc','cl_x'),
              intan=('intangibles','raw'), inv=('inventory','raw'),
              lt=('liabilities','raw'), lti=('investmentsnc','raw'),
              rec=('receivables','raw'), sti=('investmentsc','raw'))
RATIOS = {
    'ca_cl': ('ca','cl',True), 'cash_cl': ('cash','cl',True),
    'cash_at': ('cash','at',True), 'cash_lt': ('cash','lt',False),
    'cl_lt': ('cl','lt',False), 'nwc_at': ('nwc','at',False),
    'caliq_cl': ('caliq','cl',True), 'inv_act': ('inv','act',False),
    'rec_act': ('rec','act',False), 'lt_ppen': ('lt','ppen',False),
}
SIMPLE.update(act=('assetsc','raw'), ppen=('ppnenet','raw'))


def divide(num, den, require_positive):
    if den == 0 or (require_positive and den < 0):
        raise Missing('SOURCE_NULL','SOURCE_SAFE_DIV_DENOMINATOR_NULL_MODE'+('3' if require_positive else '1'))
    return num / den


def quantity(name, lag, read):
    if name in SIMPLE:
        return read(*SIMPLE[name], lag)
    if name == 'coa':
        return quantity('ca',lag,read) - quantity('cash',lag,read)
    if name == 'nca':
        return quantity('at',lag,read) - quantity('ca',lag,read)
    if name == 'ncoa':
        return quantity('nca',lag,read) - read('investmentsnc','zero',lag)
    if name == 'oa':
        return quantity('coa',lag,read) + quantity('ncoa',lag,read)
    if name == 'ncl':
        return quantity('lt',lag,read) - quantity('cl',lag,read)
    if name == 'nwc':
        return quantity('ca',lag,read) - quantity('cl',lag,read)
    if name == 'fna':
        return read('investmentsc','zero',lag) + read('investmentsnc','zero',lag)
    if name == 'caliq':
        try:
            return quantity('ca',lag,read) - quantity('inv',lag,read)
        except Missing as failure:
            if not failure.reason.startswith('SOURCE_MISSING_RAW_ROLE:'):
                raise
            return quantity('cash',lag,read) + quantity('rec',lag,read)
    if name == 'aliq':
        cash = quantity('cash',lag,read)
        coa = quantity('coa',lag,read)
        noncurrent_ex_intangibles = quantity('nca',lag,read) - read('intangibles','zero',lag)
        return cash + (3 * coa + 2 * noncurrent_ex_intangibles) / 4
    raise ValueError('UNKNOWN_BALANCE_QUANTITY:'+name)


def arithmetic(name, count, read):
    if name in RATIOS:
        x,y,positive = RATIOS[name]
        return divide(quantity(x,0,read),quantity(y,0,read),positive)
    if name == 'aliq_at':
        if count <= 12:
            raise Missing('HELD','CACHE_CALENDAR_HISTORY_NOT_ABOVE_12')
        return divide(quantity('aliq',0,read),quantity('at',12,read),True)
    base, suffix = name.split('_gr')
    lag = 36 if suffix[0] == '3' else 12
    if count <= lag:
        raise Missing('HELD','CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(lag))
    now, old = quantity(base,0,read),quantity(base,lag,read)
    if suffix.endswith('a'):
        assets = quantity('at',0,read)
        if assets <= 0:
            raise Missing('SOURCE_NULL','SOURCE_CHANGE_CURRENT_ASSETS_NOT_POSITIVE')
        return (now-old)/assets
    if old <= 0:
        raise Missing('SOURCE_NULL','SOURCE_GROWTH_LAG_NOT_POSITIVE')
    return (now-old)/old


def value_for_role(cell, field, role):
    if cell.state != KNOWN:
        if cell.state == NULL:
            if role == 'zero':
                return F(0)
            if role.endswith('_x'):
                raise Missing('HELD','HELD_UNBOUND_HELPER_FALLBACK_'+field)
            raise Missing('SOURCE_NULL','SOURCE_MISSING_RAW_ROLE:'+field)
        raise Missing('HELD',cell.state+':'+field)
    if role == 'at_x' and cell.value < 0:
        raise Missing('HELD','HELD_UNBOUND_NEGATIVE_AT_X_FALLBACK')
    if field == 'cashneq' and cell.value < 0:
        raise Missing('SOURCE_NULL','SOURCE_PREPARER_NEGATIVE_CASH_NULL')
    return cell.value


def evaluate_branch(name, dim, axis, target, score, reference, sid, cache):
    candidates = [m for m in axis if 4 <= target-m <= 18]
    month_id = max(candidates,default=None)
    asset_route = name in {'at_gr1','at_gr3'}
    if month_id is None:
        reason = 'SOURCE_NO_ACTIVE_AUTHOR_MODEL_REPORT' if asset_route else 'NO_ACTIVE_DECLARED_REPORT'
        return dict(state='SOURCE_NULL',reason=reason,raw=None,reportperiod=None,used=[],count=None)
    report, rows = axis[month_id]
    anchor = reference.anchor(month_id+4)
    count = month_id-min(axis)+1
    used = []
    if not asset_route:
        used.append(dict(dimension=dim, reportperiod=report.isoformat(),
                         source_ordinals=sorted(r.ordinal for r in rows),
                         requested_field='ROW_MEMBERSHIP_ONLY',
                         native_assumed_available_at=iso(min((r.clock for r in rows if r.state==BOUND),default=None)),
                         model_anchor_next_session_close=iso(anchor)))

    def cell_at(field,lag):
        slot = month_id-lag
        if slot not in axis:
            raise Missing('HELD','CACHE_EXACT_REPORT_MONTH_ABSENT_'+str(lag))
        rp, versions = axis[slot]
        key = dim,rp,field
        if key not in cache:
            cache[key] = chosen(versions,field,dim,rp,score,reference,sid)
        cell=cache[key]
        used.extend(dict(leaf,requested_field=field,requested_calendar_lag=lag,
                         model_anchor_next_session_close=iso(anchor) if asset_route and lag==0 else None)
                    for leaf in cell.leaves)
        return cell

    def read(field,role,lag):
        return value_for_role(cell_at(field,lag),field,role)

    try:
        if asset_route:
            lag = int(name[-1])*12
            current = cell_at('assets',0)
            # The legacy asset route exposes both examined slots even when one is unavailable.
            old = cell_at('assets',lag) if month_id-lag in axis else None
            if old is None:
                raise Missing('HELD','CACHE_EXACT_FISCAL_MONTH_LAG_ABSENT')
            if current.state!=KNOWN or old.state!=KNOWN or current.value<0 or old.value<0:
                unresolved = any(c.state not in (KNOWN,NULL) or
                                 (c.state==KNOWN and c.value<0) for c in (current,old))
                raise Missing('HELD' if unresolved else 'SOURCE_NULL','ASSET_CURRENT_OR_LAG_BRANCH_UNUSABLE')
            if count <= lag:
                raise Missing('SOURCE_NULL','CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(lag))
            if old.value <= 0:
                raise Missing('SOURCE_NULL','SOURCE_GROWTH_LAG_NOT_POSITIVE')
            raw = current.value/old.value-1
        else:
            raw = arithmetic(name,count,read)
        state,reason = 'FINITE','VALUE'
    except Missing as failure:
        raw,state,reason = None,failure.state,failure.reason
    if any(at > score for at in clocks(used)):
        raw,state,reason = None,'HELD','REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL'
    return dict(state=state,reason=reason,raw=raw,reportperiod=report.isoformat(),used=used,count=count)


def clocks(leaves):
    return [instant(ref[k]) for ref in leaves
            for k in ('native_assumed_available_at','model_anchor_next_session_close') if ref.get(k)]


def merge(a,q):
    ad,qd = a['reportperiod'],q['reportperiod']
    if a['state']=='FINITE' and (qd is not None and qd<=ad or qd is None and q['state']=='SOURCE_NULL'):
        return a, ('ARY',), 'ANNUAL_FINITE_NOT_OLDER_THAN_QUARTER'
    if q['state']=='FINITE' and (ad is not None and qd>ad or a['state']=='SOURCE_NULL'):
        return q, ('ARQ',) if ad is None or qd>ad else ('ARY','ARQ'), 'FRESHER_QUARTER_OR_PROVED_ANNUAL_NULL'
    if a['state']=='FINITE':
        if q['state']=='SOURCE_NULL':
            return a,('ARY','ARQ'),'ANNUAL_FINITE_NEWER_QUARTER_PROVED_NULL'
        return q,('ARQ',),'UNRESOLVED_POTENTIALLY_PREFERRED_QUARTER'
    if a['state']=='SOURCE_NULL':
        return q,('ARQ',) if ad is None else ('ARY','ARQ'),'ANNUAL_NULL_TAKE_QUARTERLY'
    return a,('ARY','ARQ') if qd is not None and (ad is None or qd>ad) else ('ARY',),'UNRESOLVED_POTENTIALLY_PREFERRED_ANNUAL'


def calculate(cards, vintages, targets, sample, reference):
    score = instant(sample['signal_at'])
    target = month(date(int(sample['period'][:4]),int(sample['period'][4:]),1))
    for sid in sorted(targets):
        axes, failure = catalog(vintages[sid], score)
        cache = {}
        for card in cards:
            source = card['source_id']
            name = source.rsplit(':',1)[1]
            if failure:
                chosen_branch = dict(raw=None,state='HELD',reason=failure)
                branches, required, why, used = {},(),None,[]
            else:
                branches = {dim:evaluate_branch(name,dim,axis,target,score,reference,sid,cache)
                            for dim,axis in axes.items()}
                chosen_branch, required, why = merge(branches['ARY'],branches['ARQ'])
                used = [leaf for dim in required for leaf in branches[dim]['used']]
            raw,state,reason = (chosen_branch[k] for k in ('raw','state','reason'))
            if state=='SOURCE_NULL' and (not used or reason.startswith(('NO_ACTIVE_DECLARED_REPORT',
                                                                        'SOURCE_NO_ACTIVE_AUTHOR_MODEL_REPORT'))):
                state,reason = 'HELD','NATIVE_REPORT_CATALOG_COVERAGE_NOT_PROVED:'+reason
            all_clocks = clocks(used)
            require(state!='FINITE' or (raw is not None and all_clocks and max(all_clocks)<=score),
                    'FROZEN_EXPECTATION_FINITE_CLOCK')
            yield dict(source_id=source,security_id=sid,period_id=sample['period'],component_id='raw_exact',
                       raw_exact=str(raw) if raw is not None else None, raw_kind='rational_exact',
                       source_version=card['source_version'],project_version=card['project_version'],
                       parameters=card['source_parameters'],unit_basis=card['output_unit'],
                       state=state,reason=reason,signal_available_at=iso(score),origin='REAL',
                       latest_input_available_at=iso(max(all_clocks,default=None)),
                       actual_available_at=None,actual_published_at=None,used=used,
                       branch_details=branches,required_branches=required,merge_reason=why)


def run():
    import hashlib
    import sys
    from prepare import ALL_MONEY
    a,plan,sample,targets,_ = plan_and_pins()
    here = HERE/'actual_prepared'
    checkpoint = json.loads((here/'INPUT_CHECKPOINT.json').read_bytes())
    row_file = here/'sample_rows.ndjson.gz'
    ref_file = here/'sample_reference.json'
    reference_raw = ref_file.read_bytes()
    require(sha(reference_raw)==checkpoint['reference']['sha256'],'LOCAL_REFERENCE_PIN')
    reference = Reference(json.loads(reference_raw))
    row_raw = row_file.read_bytes()
    require(sha(row_raw)==checkpoint['sample_rows']['sha256'],'LOCAL_SAMPLE_ROWS_PIN')
    vintages = {sid:[] for sid in targets}
    inputs = 0
    for line in gzip.decompress(row_raw).splitlines():
        record = json.loads(line)
        require(all(f in record['fact'] and f in record['quality'] and 'domain__'+f in record['quality']
                    for f in ALL_MONEY),'REUSABLE_THIRTY_FIELD_CHECKPOINT')
        inputs += 1
        for sid,vintage in bind(record, targets, reference):
            vintages[sid].append(vintage)
    require(inputs==checkpoint['selected_report_rows'],'SAMPLE_CHECKPOINT_ROW_COUNT')
    print(f'ORACLE_START pid={os.getpid()} reports={inputs}',flush=True)
    path = HERE/'expected_rows.ndjson.gz'
    seen, states, per_source, reasons = set(),Counter(),defaultdict(Counter),Counter()
    with gzip.open(path,'xt',encoding='utf-8',compresslevel=5) as out:
        for row in calculate(plan['operator_cards'],vintages,targets,sample,reference):
            state = row['state']
            key = tuple(row[k] for k in ('security_id','source_id','period_id','component_id'))
            require(key not in seen,'DUPLICATE_EXPECTATION_KEY')
            seen.add(key)
            states[state] += 1
            per_source[row['source_id']][state] += 1
            reasons[row['reason']] += 1
            out.write(json.dumps(row,ensure_ascii=False,default=str,separators=(',',':'))+'\n')
    require(seen=={(sid,source,sample['period'],'raw_exact')
                    for sid in targets for source in sample['sources']},'EXACT_EXPECTED_KEY_SET')
    out_paths = [p.stat().st_size for p in HERE.rglob('*') if p.is_file()]
    require(sum(out_paths)<a['output_cap'] and rss()<a['rss_cap'],'FINAL_RESOURCE_LIMIT')
    dump(HERE/'EXPECTED_READY.json',dict(status='INDEPENDENT_EXPECTATIONS_FROZEN_BEFORE_PRODUCER_OUTPUT',
        pid=os.getpid(),origin='REAL',period=sample['period'],decision_at=sample['signal_at'],keys=len(seen),
        key_sha256=hashlib.sha256(json.dumps(sorted(seen),separators=(',',':')).encode()).hexdigest(),
        result=pin(path),checkpoint=pin(here/'INPUT_CHECKPOINT.json'),states=states,source_states=per_source,
        reasons=reasons,source_count=len(per_source),sample_natives=len(targets),
        oracle_owned_checkpoint_bytes=len(row_raw)+len(reference_raw),
        rss_peak_bytes=rss(),thread_cap=2,production_result_opens=0,original_source_reads=0,
        historical_actual_publication_proven=False,effects=False))
    print(f'ORACLE_COMPLETE pid={os.getpid()} rows={len(seen)} states={dict(states)} rss={rss()}',flush=True)


if __name__=='__main__':
    run()
