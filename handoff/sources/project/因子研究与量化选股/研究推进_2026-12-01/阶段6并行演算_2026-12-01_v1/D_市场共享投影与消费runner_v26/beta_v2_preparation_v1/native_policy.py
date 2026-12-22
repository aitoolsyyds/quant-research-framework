"""Adopted C native-domain adapter. Pure rows only, no payload reads at import."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import importlib.util,math
from collections import Counter
from datetime import datetime,date
HERE=Path(__file__).resolve().parent;BASE=HERE.parent.parent

def load(name,path):
    s=importlib.util.spec_from_file_location(name,path);m=importlib.util.module_from_spec(s);sys.modules[name]=m;s.loader.exec_module(m);return m
C=load('d26_adopted_c_domain_v2',BASE/'C_A18市场数学与共享投影审查_v1/native_domain_v2_public.py')
K=load('d26_beta_a18_kernel',BASE/'A_FAM_Beta数学与投影预算_v18/math_kernel.py')
VERSION=C.VERSION

def month_clocks(calendar_rows,months,decision):
    sessions=sorted((date.fromisoformat(r['session_date']),datetime.fromisoformat(r['close']))for r in calendar_rows)
    if len({d for d,c in sessions})!=len(sessions)or any(c.tzinfo is None for d,c in sessions):raise ValueError('INVALID_CALENDAR')
    out={}
    for month in months:
        index=K.month_index(month);candidates=[c for d,c in sessions if d.year*12+d.month-1>index]
        if not candidates:raise ValueError('NO_NEXT_SESSION_FOR_MONTH:'+month)
        c=candidates[0]
        if c>decision:raise ValueError('MONTH_REFERENCE_AFTER_TARGET')
        out[month]=c
    return out

def tail_stream(rows,reference_clock,*,accepted_v16_rules=False,max_rows=526039):
    values=[];counts=Counter();n=0;held=0;samples=[];latest=None
    for r in rows:
        n+=1
        if n>max_rows:raise ValueError('MONTH_NAMESPACE_UNIQUE_DATE_BOUND')
        state,reason=C.classify(r['price_index_return'],r['return_status'],r['field_issue_mask'],r['assumed_available_at'],reference_clock,accepted_v16_rules=accepted_v16_rules)
        counts[state+':'+reason]+=1
        if state=='VALID':
            values.append(float(r['price_index_return']));at=r['assumed_available_at'];latest=max(latest,at)if latest else at
        elif state=='HELD':
            held+=1
            if len(samples)<10:samples.append({'bucket':r['v16_bucket'],'file_ordinal':r['v16_file_ordinal'],'reason':reason})
    common={'definition_version':VERSION,'population_rows':n,'valid_rows':len(values),'reason_counts':dict(counts),'held_rows':held,'held_locator_examples':samples,'reference_assumed_at':reference_clock.isoformat(),'latest_valid_assumed_at':latest.isoformat()if latest else None,'actual_available_at':None,'actual_published_at':None}
    if held:return dict(common,value=None,status='HELD_REFERENCE_MONTH')
    if not values:return dict(common,value=None,status='NATIVE_EMPTY_AFTER_QUALITY_FILTER')
    out=K.tail_factor(values);out.update(common)
    if not out['status'].startswith('FINITE_'):out['status']='HELD_'+out['status'].removeprefix('HELD_')
    return out

def beta_window(rows,tail,month_reference,*,accepted_v16_rules=False):
    # Caller provides one class, ordered unique observed months. Do not drop any
    # row before last120; explicit absent months are not manufactured.
    indices=[K.month_index(r['month'])for r in rows]
    if indices!=sorted(set(indices)):raise ValueError('DUPLICATE_OR_UNSORTED_MONTH')
    rows=rows[-120:];pairs=[];details=[];held=[];clocks=[]
    for r in rows:
        month=r['month'];reference=month_reference.get(month)
        if reference is None:y_state,y_reason='HELD','NO_OWN_MONTH_REFERENCE_CLOCK'
        else:y_state,y_reason=C.classify(r['monthly_price_index_return_last_observed'],r['monthly_return_status'],r['endpoint_field_issue_mask'],r['assumed_available_at'],reference,daily=False,accepted_v16_rules=accepted_v16_rules)
        t=tail.get(month)
        if t and t['status'].startswith('FINITE_'):x_state,x_reason='VALID',t['status'];x=float(t['value'])
        elif t and t['status']=='NATIVE_EMPTY_AFTER_QUALITY_FILTER':x_state,x_reason='KNOWN_EXCLUDED',t['status'];x=None
        else:x_state,x_reason='HELD',(t or {}).get('status','NO_MARKET_MONTH');x=None
        y=float(r['monthly_price_index_return_last_observed'])if y_state=='VALID'else None
        if x is not None and not math.isfinite(x):x_state,x_reason='HELD','NONFINITE_MATHEMATICAL_X'
        d={'month':month,'y_state':y_state,'y_reason':y_reason,'x_state':x_state,'x_reason':x_reason,'locator':{'bucket':r['v16_bucket'],'file_ordinal':r['v16_file_ordinal']}}
        details.append(d);pairs.append({'month':month,'ret':y if y_state=='VALID'else None,'tailex':x if x_state=='VALID'else None,'x':x,'y':y,'x_state':x_state,'y_state':y_state})
        if 'HELD'in(y_state,x_state):held.append(d)
        # Own reference clock is a conservative availability upper bound and
        # avoids claiming enum-excluded unknown clocks as actual publication.
        if reference:clocks.append(reference)
    domain=C.window_domain(pairs)
    out={'definition_version':VERSION,'window_observed_rows':len(rows),'pairs':domain['pairs'],'window_details':details,'latest_required_assumed_at':max(clocks).isoformat()if clocks else None,'actual_available_at':None,'actual_published_at':None,'value':None}
    if domain['state']=='HELD_REQUIRED_OBSERVED_WINDOW_INPUT':return dict(out,status=domain['state'],held_rows=held)
    if domain['state']=='NATIVE_LT72_VALID_PAIRS':return dict(out,status=domain['state'])
    z=K.rolling_beta(pairs)[-1];out.update(z)
    if out['status']=='LT72_PAIRS':out['status']='NATIVE_LT72_VALID_PAIRS'
    return out
