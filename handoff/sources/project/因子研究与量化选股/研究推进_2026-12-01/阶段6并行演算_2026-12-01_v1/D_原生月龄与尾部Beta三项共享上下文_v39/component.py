"""Synthetic supplied native-month age/FAM and full-reference tail Beta. No data reader."""
from pathlib import Path
from datetime import datetime, date, timezone
from copy import deepcopy
from collections import Counter
import importlib.util
import sys
import math
import re

HERE = Path(__file__).resolve().parent
BASE = HERE.parent

def module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    m = importlib.util.module_from_spec(spec)
    sys.modules[name] = m
    spec.loader.exec_module(m)
    return m

K = module('_D39_A18_PURE', BASE/'A_FAM_Beta数学与投影预算_v18/math_kernel.py')
Q = module('_D39_QCUT_PURE', BASE/'A_完整总体与市场余项_v9/source_qcut.py')
N = module('_D39_NATIVE_BETA_V2', BASE/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py')
S = module('_D39_FAM_STRICT_STATE', BASE/'D_市场共享投影与消费runner_v26/status_policy.py')
VERSION = 'NATIVE3_SUPPLIED_ARTIFICIAL_CONTEXT_1'
SOURCE = '9f053398c4995651d822e90d81526d0644c6f3e5'
SPECS = {'OSAP:2026.10:FirmAge': (K.AGE_VERSION, 'native_observed_month_count'),
         'OSAP:2026.10:FirmAgeMom': (K.FAM_VERSION, 'simple_price_index_momentum'),
         'OSAP:2026.10:BetaTailRisk': (N.VERSION, 'price_index_return_per_tail_exposure')}
UNITS = dict(age='OBSERVED_MONTH_COUNT', nominal='USD_PER_UNADJUSTED_CLASS_SHARE',
             monthly_return='NATIVE_LAST_OBSERVED_MONTH_PRICE_INDEX_RETURN',
             daily_return='NATIVE_CONSECUTIVE_SESSION_PRICE_INDEX_RETURN')

def at(s):
    if s is None:
        return None
    d = datetime.fromisoformat(s)
    if d.tzinfo is None:
        raise ValueError('AWARE_CLOCK_REQUIRED')
    return d.astimezone(timezone.utc)

def month(s):
    if type(s) is not str or not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])', s):
        raise ValueError('YYYY_MM_REQUIRED')
    date(int(s[:4]), int(s[5:]), 1)
    return K.month_index(s)

def synthetic_id(s):
    if not isinstance(s,str) or not re.fullmatch(r'ARTIFICIAL:[1-9][0-9]*',s):
        raise ValueError('SYNTHETIC_CLASS_ID_REQUIRED')
    return int(s.split(':')[1])

def request(sid):
    project, unit = SPECS[sid]
    return dict(source_id=sid, source_version=SOURCE, project_version=project,
                context_version=VERSION, unit=unit, purpose='stage6_numeric_validation')

class Context:
    def __init__(self, dto):
        if dto.get('origin')!='ARTIFICIAL' or dto.get('synthetic') is not True or dto.get('version')!=VERSION:
            raise ValueError('EXPLICIT_SYNTHETIC_CONTEXT_REQUIRED')
        self.dto=deepcopy(dto)
        dto=self.dto
        self.monthly={}
        self.daily={}
        self.references={}
        self.tail_cache={}
        self.namespace=dto['namespace']
        if len(self.namespace)!=len(set(self.namespace)):
            raise ValueError('DUPLICATE_NATIVE_NAMESPACE')
        for sid in self.namespace:
            synthetic_id(sid)
        for row in dto['monthly']:
            sid=row['security_id'];m=month(row['month'])
            if sid not in self.namespace:
                raise ValueError('UNDECLARED_MONTHLY_CLASS')
            key=(sid,m)
            if key in self.monthly:
                raise ValueError('DUPLICATE_NATIVE_MONTH')
            if not row['locator'].startswith('ARTIFICIAL:'):
                raise ValueError('SYNTHETIC_LOCATOR_REQUIRED')
            self.monthly[key]=row
        seen=set()
        for row in dto['daily']:
            sid=row['security_id'];d=date.fromisoformat(row['date']);m=month(row['date'][:7])
            key=(sid,row['date'])
            if sid not in self.namespace or key in seen:
                raise ValueError('UNKNOWN_OR_DUPLICATE_DAILY_CLASS_DATE')
            if not row['locator'].startswith('ARTIFICIAL:'):
                raise ValueError('SYNTHETIC_LOCATOR_REQUIRED')
            seen.add(key);self.daily.setdefault(m,[]).append(row)
        for ref in dto['references']:
            m=month(ref['month'])
            if m in self.references:
                raise ValueError('DUPLICATE_REFERENCE_MONTH')
            c=at(ref['reference_at'])
            if c is None or c.year*12+c.month-1<=m:
                raise ValueError('REFERENCE_MUST_FOLLOW_COMPLETE_MONTH')
            self.references[m]=ref

    def history_complete(self, sid):
        return self.dto['monthly_history_complete'].get(sid) is True

    def adapt(self, raw, clock):
        """DTO/schema adaptation only. Derived return policy and all arithmetic are frozen imports."""
        sid=raw['security_id'];a=at(raw.get('assumed_available_at'))
        age_error=price_error=return_error=None
        if (type(raw['vendor_observed_month_count']) is not int or raw['vendor_observed_month_count']<1
            or type(raw['vendor_left_censored']) is not bool or raw['units'].get('age')!=UNITS['age']):
            age_error='HELD_NATIVE_AGE_TYPE_OR_UNIT'
        origin=date.fromisoformat(raw['vendor_history_origin'])
        if (origin==date(1997,12,31))!=raw['vendor_left_censored']:
            age_error='HELD_NATIVE_CENSOR_ORIGIN_CONFLICT'
        if a is None or a>clock:
            age_error='HELD_NATIVE_OBSERVATION_CLOCK'
        p=raw.get('last_observed_closeunadj')
        if (raw['units'].get('nominal')!=UNITS['nominal'] or type(raw.get('nominal_price_quality_ready')) is not bool
            or not raw['nominal_price_quality_ready'] or isinstance(p,bool) or p is None or not math.isfinite(float(p))):
            price_error='HELD_NOMINAL_PRICE_UNIT_OR_QUALITY'
        if raw['units'].get('monthly_return')!=UNITS['monthly_return']:
            return_error='HELD_MONTHLY_RETURN_ROLE_OR_UNIT'
        v=raw.get('monthly_price_index_return_last_observed')
        if isinstance(v,bool):
            return_error='HELD_MONTHLY_RETURN_BOOL'
        state=S.classify(v,raw['monthly_return_status'],a,clock,'monthly',S.STRICT,
                         quality_mask=raw['endpoint_field_issue_mask'])
        row=dict(raw,permaticker=synthetic_id(sid),assumed_available_at=a,vendor_history_origin=origin,
                 nominal_price_state='VALID' if price_error is None else 'UNKNOWN',
                 nominal_price_quality_ready=price_error is None,return_state=state.state,
                 return_reason=return_error or state.reason,
                 v16_locator={'kind':'ARTIFICIAL_MONTHLY','locator':raw['locator']})
        if return_error:
            row['return_state']='HELD'
        return row,age_error,price_error,return_error

    def tail(self,m):
        if m in self.tail_cache:
            return self.tail_cache[m]
        ref=self.references.get(m);raw=self.daily.get(m,[])
        reason=None
        if ref is None:
            result=dict(status='HELD_MISSING_REFERENCE_MONTH',value=None,census=[])
            self.tail_cache[m]=result;return result
        c=at(ref['reference_at']);known=at(ref.get('known_at'))
        candidates={(r['security_id'],r['date'])for r in raw}
        declared=[tuple(k)for k in ref['candidate_keys']]
        if (ref.get('complete')is not True or ref.get('namespace')!=self.namespace or
            len(declared)!=len(set(declared)) or set(declared)!=candidates):
            reason='HELD_INCOMPLETE_DAILY_REFERENCE_CENSUS'
        if ref.get('rule_profile')!='SYNTHETIC_ACCEPTED_V16_ENUM_SEMANTICS':
            reason='HELD_UNBOUND_RETURN_ENUM_PROFILE'
        if known is None or known>c:
            reason='HELD_REFERENCE_QUALIFICATION_CLOCK'
        adapted=[];census=[]
        for i,r in enumerate(raw):
            issue=None
            if r['unit']!=UNITS['daily_return'] or isinstance(r['price_index_return'],bool):
                issue='HELD_DAILY_RETURN_ROLE_OR_TYPE'
            a=at(r.get('assumed_available_at'))
            state,why=N.C.classify(r['price_index_return'],r['return_status'],r['field_issue_mask'],a,c,
                                   accepted_v16_rules=True)
            if issue:
                state,why='HELD',issue
            census.append(dict(locator=r['locator'],security_id=r['security_id'],date=r['date'],state=state,reason=why))
            if state=='HELD':
                reason=reason or 'HELD_REFERENCE_MONTH'
            adapted.append(dict(price_index_return=r['price_index_return'],return_status=r['return_status'],
                field_issue_mask=r['field_issue_mask'],assumed_available_at=a,v16_bucket=0,v16_file_ordinal=i))
        if reason:
            result=dict(status=reason,value=None,population_rows=len(raw),reason_counts=dict(Counter(x['state']+':'+x['reason']for x in census)))
        else:
            result=N.tail_stream(adapted,c,accepted_v16_rules=True,max_rows=max(1,len(raw)))
        result.update(census=census,reference_at=ref['reference_at'],pool_known_at=ref['known_at'])
        self.tail_cache[m]=result
        return result


def calculate(req,dto):
    if req!=request(req['source_id']):
        raise ValueError('EXACT_ADOPTED_NATIVE_REQUEST_REQUIRED')
    ctx=dto if isinstance(dto,Context) else Context(dto)
    output=[];diagnostics=[];seen=set()
    for schedule in ctx.dto['schedules']:
        m=month(schedule['month']);clock=at(schedule['signal_available_at']);pool=schedule['pool']
        if clock is None or len(pool['members'])!=len(set(pool['members'])):
            raise ValueError('INVALID_TARGET_POOL')
        if any(sid not in ctx.namespace for sid in pool['members']):
            raise ValueError('UNKNOWN_TARGET_CLASS')
        if len(schedule['output_members'])!=len(set(schedule['output_members'])) or any(sid not in pool['members']for sid in schedule['output_members']):
            raise ValueError('DUPLICATE_OR_UNQUALIFIED_OUTPUT_CLASS')
        poolclock=at(pool['known_at']);pool_error=None
        if pool.get('complete')is not True or poolclock is None or poolclock>clock:
            pool_error='HELD_TARGET_POOL_CONTEXT'
        fam={};fam_errors={};fam_clocks=[];fam_reference=[]
        if req['source_id'].endswith('FirmAgeMom') and pool_error is None:
            safe=[];endpoint_error=None
            for sid in pool['members']:
                raw=ctx.monthly.get((sid,m))
                if not ctx.history_complete(sid):
                    endpoint_error='HELD_INCOMPLETE_FAM_ENDPOINT_POOL'
                if raw is None:
                    continue
                row,ae,pe,re=ctx.adapt(raw,clock)
                fam_reference.append(raw['locator'])
                if row['assumed_available_at'] is not None:
                    fam_clocks.append(row['assumed_available_at'])
                if ae or (pe and row['vendor_observed_month_count']>=12):
                    endpoint_error=ae or pe
                else:
                    safe.append(row)
            if endpoint_error:
                fam_errors={sid:endpoint_error for sid in pool['members']}
            else:
                for sid in pool['members']:
                    for j in range(1,6):
                        raw=ctx.monthly.get((sid,m-j))
                        if raw is None:
                            continue
                        row,ae,pe,re=ctx.adapt(raw,clock)
                        prefilter=K.price_age_filter(row) if ae is None else 'HELD'
                        if ae or (not prefilter.startswith('EXCLUDED_') and (pe or re or row['return_state']=='HELD')):
                            fam_errors.setdefault(sid,ae or pe or re or row['return_reason'])
                        # Future row is never passed to arithmetic. Required youngest-lag invalidity is retained separately.
                        if ae is None:
                            safe.append(row)
                fam={x['permaticker']:x for x in K.fam_endpoint(safe,[synthetic_id(s)for s in pool['members']],schedule['month'],clock,lambda ages:Q.source(ages,5)[0])}
        for sid in schedule['output_members']:
            key=(sid,m)
            if key in seen:
                raise ValueError('DUPLICATE_OUTPUT_KEY')
            seen.add(key)
            value=None;state='HELD';reason=pool_error;detail={};locators=[];clocks=[poolclock]if poolclock else[]
            raw=ctx.monthly.get((sid,m))
            if reason is None and not ctx.history_complete(sid):
                reason='HELD_UNKNOWN_MONTHLY_HISTORY'
            if reason is None and raw is None:
                state,reason='SOURCE_NULL','NO_OBSERVED_TARGET_MONTH'
            elif reason is None and req['source_id'].endswith('FirmAge'):
                row,ae,pe,re=ctx.adapt(raw,clock);reason=ae
                if ae is None:
                    detail=K.standalone_age([row],[synthetic_id(sid)],schedule['month'],clock)[0]
                    value=detail['value'];state='FINITE'if value is not None else'SOURCE_NULL';reason=detail['status']
                    if reason=='SOURCE_STYLE_LEFT_BOUNDARY_EXCLUDED':
                        reason='NATIVE_VENDOR_LEFT_BOUNDARY_EXCLUDED'
                locators=[raw['locator']];clocks+=[at(raw.get('assumed_available_at'))]
            elif reason is None and req['source_id'].endswith('FirmAgeMom'):
                detail=fam.get(synthetic_id(sid),{})
                if not detail:
                    reason=fam_errors.get(sid,'HELD_FAM_CONTEXT')
                    locators=fam_reference[:];clocks+=fam_clocks
                else:
                    reason=detail['status'];value=detail['value'];state='FINITE'if value is not None else'SOURCE_NULL'
                    # Only youngest-quintile momentum depends on five returns.
                    if detail.get('age_quintile')==1 and sid in fam_errors:
                        value,state,reason=None,'HELD','HELD_REQUIRED_FAM_LAG:'+fam_errors[sid]
                    locators=fam_reference[:];clocks+=fam_clocks
                    if detail.get('age_quintile')==1:
                        for j in range(1,6):
                            lag=ctx.monthly.get((sid,m-j))
                            if lag:
                                locators.append(lag['locator']);clocks.append(at(lag.get('assumed_available_at')))
            elif reason is None:
                history=[r for (s,mi),r in ctx.monthly.items()if s==sid and mi<=m]
                history.sort(key=lambda r:r['month']);history=history[-120:]
                monthly=[];tails={};references={}
                for i,r in enumerate(history):
                    a=at(r.get('assumed_available_at'));mi=month(r['month']);ref=ctx.references.get(mi)
                    if ref:
                        references[r['month']]=at(ref['reference_at'])
                        clocks+=[at(ref['reference_at']),at(ref['known_at'])]
                    tail=ctx.tail(mi);tails[r['month']]=tail
                    if r['units'].get('monthly_return')!=UNITS['monthly_return'] or isinstance(r['monthly_price_index_return_last_observed'],bool):
                        reason='HELD_REQUIRED_BETA_MONTHLY_ROLE_OR_TYPE'
                    monthly.append(dict(month=r['month'],monthly_price_index_return_last_observed=r['monthly_price_index_return_last_observed'],monthly_return_status=r['monthly_return_status'],endpoint_field_issue_mask=r['endpoint_field_issue_mask'],assumed_available_at=a,v16_bucket=0,v16_file_ordinal=i))
                    locators.append(r['locator']);locators.extend(x['locator']for x in tail['census'])
                if reason is None:
                    detail=N.beta_window(monthly,tails,references,accepted_v16_rules=True)
                    value=detail['value'];state='FINITE'if value is not None else'HELD'if detail['status'].startswith('HELD')else'SOURCE_NULL';reason=detail['status']
                detail=dict(beta=detail,tail_months={p:dict(t)for p,t in tails.items()})
            clocks=[c for c in clocks if c is not None]
            latest=max(clocks).isoformat()if clocks else None
            if clocks and max(clocks)>clock:
                value,state,reason=None,'HELD','FUTURE_REQUIRED_CONTEXT_CLOCK'
            if reason and reason.startswith('HELD'):
                value,state=None,'HELD'
            output.append(dict(source_id=req['source_id'],original_definition_version=SOURCE,
                project_definition_version=req['project_version'],context_version=VERSION,
                security_id=sid,period_id=schedule['month'].replace('-',''),period_convention='YYYYMM',
                signal_available_at=schedule['signal_available_at'],latest_input_available_at=latest,
                raw_value=value,value_status=state,value_kind='integer'if req['source_id'].endswith('FirmAge')else'float',
                unit_basis=req['unit'],reason=reason,input_locators=sorted(set(locators)),direction=None,
                actual_published_at=None,actual_available_at=None,availability_basis='EXPLICIT_SYNTHETIC_ASSUMED_NATIVE_CONTEXT'))
            diagnostics.append(dict(security_id=sid,period_id=schedule['month'],detail=detail))
    return deepcopy(dict(rows=output,diagnostics=diagnostics,origin='ARTIFICIAL',context_version=VERSION,
                         equivalence='NATIVE_OBSERVED_AGE_PRICE_INDEX_NOT_ISSUER_IPO_CRSP_OR_TOTAL_WEALTH'))
