"""Independent exact-window arithmetic and high-precision references."""
import sys
from decimal import Decimal, ROUND_HALF_EVEN, localcontext
from fractions import Fraction as F
from pathlib import Path

C104=Path(__file__).resolve().parent.parent/'C_财报75严格四季流量事前独立预期_v104'
sys.path.insert(0,str(C104))
try:
    from flow_oracle import temporal as T, quarter_window, annualized
finally:
    sys.path.pop(0)

LIMIT={'gmar_ch5':60,'gpoa_ch5':60,'ocfq_saleq_std':45,'saleq_su':36}
LONG={'gmar_ch5':'revenue','gpoa_ch5':'assets'}
VOL_LAGS=tuple(range(0,48,3))
HISTORY_LAGS=tuple(range(3,27,3))
ABS=REL=Decimal('1e-12')
Missing=T.Missing
value_for_role=T.value_for_role

def decimal(value):
    return Decimal(value.numerator)/Decimal(value.denominator)

def mean_variance(values):
    n=len(values)
    if n<2:
        raise ValueError('sample n<2')
    mean=sum(values,F(0))/n
    return mean,sum(((x-mean)**2 for x in values),F(0))/(n-1)

def reference_decimal(variance,numerator=None):
    with localcontext() as ctx:
        ctx.prec,ctx.rounding=100,ROUND_HALF_EVEN
        root=decimal(variance).sqrt()
        return root if numerator is None else decimal(numerator)/root

def comparable(observed,reference):
    """Accept the exact rational encoding of a finite Decimal80, never an exact radical claim."""
    observed=F(observed)
    with localcontext() as ctx:
        ctx.prec,ctx.rounding=120,ROUND_HALF_EVEN
        return abs(decimal(observed)-reference)<=ABS+REL*abs(reference)

def result_null(reason):
    raise Missing('SOURCE_NULL',reason)

def evaluate(name,dim,count,get,single,stats):
    if dim=='ARY' and name not in LONG:
        result_null('SOURCE_ANNUAL_SINGLE_QUARTER_FIELDS_EXPLICIT_NULL')
    limit=LIMIT[name]
    if count<=limit:
        raise Missing('HELD','CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(limit))

    if name in LONG:
        field=LONG[name]
        role='at_x' if field=='assets' else 'raw'

        def margin(lag,label):
            denominator=get(field,lag,role)
            if denominator<=0:
                result_null('SOURCE_'+label+'_RATIO_DEN_NOT_POSITIVE')
            if dim=='ARY':
                try:
                    return get('gp',lag,'raw')/denominator
                except Missing as e:
                    if not e.reason.startswith('SOURCE_MISSING_RAW_ROLE:'):
                        raise
            return (get('revenue',lag,'raw')-get('cor',lag,'raw'))/denominator

        return margin(0,'CURRENT')-margin(60,'OLD')

    if name=='ocfq_saleq_std':
        samples=[]
        for lag in VOL_LAGS:
            sales=single('revenue',lag)
            if sales is not None and sales>0:
                cash=single('ncfo',lag)
                if cash is not None:
                    samples.append((lag,cash/sales))
        stats.update(window_calendar_lags=VOL_LAGS, paired_lags=[lag for lag,_ in samples], effective_n=len(samples))
        if len(samples)<8:
            result_null('SOURCE_VOLQ_N_LT8')
        values=[v for _,v in samples]
        numerator=None
    elif name=='saleq_su':
        now,prior=single('revenue',0),single('revenue',12)
        if now is None or prior is None:
            result_null('SOURCE_CURRENT_D12_SALES_NULL')
        samples=[]
        for lag in HISTORY_LAGS:
            lhs,rhs=single('revenue',lag),single('revenue',lag+12)
            if lhs is not None and rhs is not None:
                samples.append((lag,lhs-rhs))
        stats.update(forecast_past_lags=HISTORY_LAGS,paired_lags=[lag for lag,_ in samples],effective_n=len(samples))
        if len(samples)<7:
            result_null('SOURCE_SURPRISE_N_NOT_GT6')
        values=[v for _,v in samples]
        numerator=now-prior
    else:
        raise ValueError(name)
    mean,variance=mean_variance(values)
    sd=reference_decimal(variance)
    stats.update(mean_rational=str(mean),variance_rational=str(variance),sd_decimal100=str(sd),
                 ddof=1,numeric_precision=100,sample_rationals=[str(v) for v in values])
    if name=='ocfq_saleq_std':
        return sd
    if not variance:
        result_null('SOURCE_SURPRISE_OLD_SD_ZERO')
    centered=numerator-mean
    stats['centered_change_rational']=str(centered)
    return reference_decimal(variance,centered)

def branch(name,dim,axis,target,score,calendar,sid,cache,windows):
    months=[m for m in axis if 4<=target-m<=18]
    if not months:
        return dict(raw=None,state='SOURCE_NULL',reason='NO_ACTIVE_DECLARED_REPORT',
                    reportperiod=None,used=[],statistics={},unobserved_slots=[])
    end=max(months)
    report,rows=axis[end]
    used=[dict(requested_field='ROW_MEMBERSHIP_ONLY',dimension=dim,reportperiod=report.isoformat(),
               source_ordinals=sorted(r.ordinal for r in rows),
               native_assumed_available_at=T.iso(min((r.clock for r in rows if r.state==T.BOUND),default=None)),
               model_anchor_next_session_close=T.iso(calendar.anchor(end+4)))]
    count, stats, unobserved = end-min(axis)+1, {}, []
    def atom(field,month):
        rp,versions=axis[month]
        key=dim,rp,field
        if key not in cache:
            cache[key]=T.chosen(versions,field,dim,rp,score,calendar,sid)
        return cache[key]
    def obtain(field,lag,role,single):
        slot=end-lag
        if slot not in axis:
            if single:
                unobserved.append(dict(field=field,calendar_lag=lag,report_month=T.monthtext(slot),
                                       state='NO_REPORT_IN_SCOPED_MODEL_AXIS',physical_ordinal=None,
                                       provider_source_null_asserted=False))
                return None
            raise Missing('HELD','CACHE_EXACT_REPORT_MONTH_ABSENT_'+str(lag))
        strict=dim=='ARQ' and not single and (field in ('revenue','cor'))
        if strict:
            if slot not in windows:
                windows[slot]=quarter_window(axis,slot)
            slots,valid,q,cadence_difference=windows[slot]
            if cadence_difference:
                stats.setdefault('strict4q_calendar_cadence_conflicts',[])
                label=T.monthtext(slot)
                if label not in stats['strict4q_calendar_cadence_conflicts']:
                    stats['strict4q_calendar_cadence_conflicts'].append(label)
            cell=annualized([atom(field,m) for m in slots],valid,q)
        else:
            cell=atom(field,slot)
        used.extend(dict(leaf,requested_field=field,requested_calendar_lag=lag,requested_role=role,
                         strict4q=strict,single_quarter=single) for leaf in cell.leaves)
        if single and cell.state==T.NULL:
            if field=='ncfo':
                raise Missing('HELD','HELD_QUARTER_NCFO_FALLBACK_IBQ_DP_WCAPT_UNBOUND')
            return None
        value=value_for_role(cell,field,role)
        if not single and field=='revenue' and value<0:
            raise Missing('HELD','HELD_NEGATIVE_SALE_UNBOUND_REVT_ALTERNATIVE')
        return value
    def get(field,lag,role):
        return obtain(field,lag,role,False)
    def single(field,lag):
        return obtain(field,lag,'raw',True)
    try:
        raw=evaluate(name,dim,count,get,single,stats)
        state,reason='FINITE','VALUE'
    except Missing as failure:
        raw,state,reason=None,failure.state,failure.reason
    if any(at>score for at in T.clocks(used)):
        raw,state,reason=None,'HELD','REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL'
    return dict(raw=raw,state=state,reason=reason,reportperiod=report.isoformat(),used=used,count=count,
                statistics=stats,unobserved_slots=unobserved)
