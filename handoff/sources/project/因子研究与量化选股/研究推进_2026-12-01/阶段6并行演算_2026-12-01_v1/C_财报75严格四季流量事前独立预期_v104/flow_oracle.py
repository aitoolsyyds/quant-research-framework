"""Exact independent formula and report-slot evaluation for the 75 JKP flow definitions."""
import sys
from collections import Counter
from fractions import Fraction as F
from pathlib import Path

C102 = Path(__file__).resolve().parent.parent/'C_财报47余额增长事前独立预期_v102'
sys.path.insert(0,str(C102))
try:
    import oracle as temporal
finally:
    sys.path.pop(0)

Missing, Field = temporal.Missing, temporal.Field
KNOWN, NULL = temporal.KNOWN, temporal.NULL

RATIO = {
    'ebit_at':('ebit','assets',False,0), 'ebit_int':('ebit','intexp',False,0),
    'ebit_sale':('ebit','revenue',False,0), 'ebitda_at':('ebitda','assets',False,0),
    'ebitda_ppen':('ebitda','ppnenet',False,0), 'ebitda_sale':('ebitda','revenue',False,0),
    'gp_at':('gross','assets',False,0), 'gp_atl1':('gross','assets',True,12),
    'gp_ppen':('gross','ppnenet',False,0), 'gp_sale':('gross','revenue',False,0),
    'pi_sale':('ebt','revenue',False,0), 'rd_at':('rnd','assets',False,0),
    'rd_sale':('rnd','revenue',False,0), 'ocf_at':('ncfo','assets',True,0),
    'ocf_cl':('ncfo','liabilitiesc',False,0), 'ocf_sale':('ncfo','revenue',False,0),
    'fincf_at':('ncff','assets',False,0), 'profit_cl':('ebitda','liabilitiesc',False,0),
    'dbnetis_at':('ncfdebt','assets',False,0), 'eqnetis_at':('ncfcommon','assets',False,0),
    'netis_at':('financing','assets',False,0), 'eqnpo_at':('payout','assets',False,0),
    'opex_at':('cost','assets',False,0), 'sale_nwc':('revenue','working_capital',True,0),
}
GROWTH_COMPONENTS = {
    'sale':'revenue','cogs':'cor','sga':'sgna','dp':'depamor','tax':'taxexp',
    'ebit':'ebit','ebitda':'ebitda','gp':'gross','ocf':'ncfo','fincf':'ncff',
    'dbnetis':'ncfdebt','eqnetis':'ncfcommon','netis':'financing','eqnpo':'payout','ope':'earnings_net_interest',
    'opex':'cost',
}
MODE3_CHANGE = frozenset(('ocf','fincf','dbnetis','eqnetis','netis','eqnpo','ope'))
DAYS = {'ap_days':('payables','cor'), 'rec_days':('receivables','revenue'),
        'inv_days':('inventory','cor')}
TURNOVER = {'at_turnover':('revenue','assets'), 'rec_turnover':('revenue','receivables'),
            'inv_turnover':('cor','inventory')}
ABNORMAL = {'dsale_dinv':('revenue','inventory'), 'dsale_drec':('revenue','receivables'),
            'dgp_dsale':('gross','revenue'), 'dsale_dsga':('revenue','sgna')}
ROLE = {'assets':'at_x','assetsc':'ca_x','liabilitiesc':'cl_x'}

def source_null(reason):
    raise Missing('SOURCE_NULL',reason)

def held(reason):
    raise Missing('HELD',reason)

def divide(num, den, strict_positive=False):
    if den==0 or strict_positive and den<0:
        source_null('SOURCE_SAFE_DIV_DENOMINATOR_NULL_MODE'+('3' if strict_positive else '1'))
    return num/den

def growth_lag(name):
    try:
        base,suffix=name.split('_gr')
    except ValueError:
        return None
    if base not in GROWTH_COMPONENTS or suffix not in ('1','3','1a','3a'):
        return None
    return base,suffix,12*int(suffix[0])

def requirement(name):
    if name in RATIO:
        return RATIO[name][3]
    if name in DAYS or name in TURNOVER or name in ('cash_conversion','ap_turnover','saleq_gr1','ocf_at_chg1','op_atl1'):
        return 12
    if name in ABNORMAL:
        return 24
    if name in ('tax_pi','op_at'):
        return 0
    if name in ('cfoa_ch5','rd5_at'):
        return {'cfoa_ch5':60,'rd5_at':48}[name]
    parts=growth_lag(name)
    if parts:
        return parts[2]
    raise ValueError('UNKNOWN_SOURCE:'+name)

def amount(name, lag, dim, get):
    if name=='gross':
        if dim=='ARY':
            try:
                return get('gp',lag,'raw')
            except Missing as e:
                if not e.reason.startswith('SOURCE_MISSING_RAW_ROLE:'):
                    raise
        return get('revenue',lag,'raw')-get('cor',lag,'raw')
    if name=='financing':
        return get('ncfcommon',lag,'raw')+get('ncfdebt',lag,'raw')
    if name=='payout':
        signed=get('ncfdiv',lag,'raw')
        if signed>0:
            held('HELD_POSITIVE_NCFDIV_SIGN_REVERSAL_UNRESOLVED')
        return -signed-get('ncfcommon',lag,'raw')
    if name=='working_capital':
        return get('assetsc',lag,'ca_x')-get('liabilitiesc',lag,'cl_x')
    if name=='cost':
        return get('cor',lag,'raw')+get('opex',lag,'raw')
    if name=='earnings_net_interest':
        return get('ebitda',lag,'raw')-get('intexp',lag,'raw')
    return get(name,lag,ROLE.get(name,'raw'))

def mean_balance(field, val):
    amounts = []
    for lag in (0,12):
        try:
            amounts.append(val(field,lag))
        except Missing as exc:
            if not exc.reason.startswith('SOURCE_MISSING_RAW_ROLE:'):
                raise
    if not amounts:
        source_null('SOURCE_MEAN_YEAR_BOTH_NULL')
    return sum(amounts)/len(amounts)

def arithmetic(name, dim, count, get):
    if name=='saleq_gr1' and dim=='ARY':
        source_null('SOURCE_ANNUAL_SALE_QTR_EXPLICIT_NULL')
    limit=requirement(name)
    if limit and count<=limit:
        held('CACHE_CALENDAR_HISTORY_NOT_ABOVE_'+str(limit))

    def val(field,lag=0):
        return amount(field,lag,dim,get)

    def days(stock,flow):
        return divide(365*mean_balance(stock,val),val(flow))

    if name in RATIO:
        num,den,positive,lag=RATIO[name]
        return divide(val(num),val(den,lag),positive)
    if name in DAYS:
        return days(*DAYS[name])
    if name in TURNOVER:
        flow,stock=TURNOVER[name]
        return divide(val(flow),mean_balance(stock,val))
    if name=='cash_conversion':
        result=days(*DAYS['inv_days'])+days(*DAYS['rec_days'])-days(*DAYS['ap_days'])
        if result<0:
            source_null('SOURCE_CASH_CONVERSION_NEGATIVE_FILTER_NULL')
        return result
    if name=='ap_turnover':
        purchases=val('cor')+val('inventory')-val('inventory',12)
        return divide(purchases,mean_balance('payables',val))
    if name=='tax_pi':
        profit=val('ebt')
        if profit<=0:
            source_null('SOURCE_NATIVE_EBT_NOT_POSITIVE')
        return val('taxexp')/profit
    if name in ('op_at','op_atl1'):
        assets=val('assets',limit)
        if assets<=0:
            source_null('SOURCE_POSITIVE_ASSET_REQUIRED')
        return (val('ebitda')+get('rnd',0,'zero'))/assets
    if name=='rd5_at':
        total=sum((5-i)*val('rnd',12*i) for i in range(5))/5
        return divide(total,val('assets'),True)
    if name in ('ocf_at_chg1','cfoa_ch5'):
        return divide(val('ncfo'),val('assets'),True)-divide(val('ncfo',limit),val('assets',limit),True)
    if name in ABNORMAL:
        def change_to_history(field):
            current=val(field)
            past=val(field,12)+val(field,24)
            if past<=0:
                source_null('SOURCE_CE_OLD_SUM_NOT_POSITIVE')
            return 2*current/past-1
        lhs,rhs=ABNORMAL[name]
        return change_to_history(lhs)-change_to_history(rhs)
    if name=='saleq_gr1':
        now=get('revenue',0,'single_raw')
        then=get('revenue',12,'single_raw')
        if then<=0:
            source_null('SOURCE_LAG_QUARTER_SALE_NOT_POSITIVE')
        return (now-then)/then
    base,suffix,lag=growth_lag(name)
    field=GROWTH_COMPONENTS[base]
    if base=='opex':
        old=val(field,lag)
        if old<=0:
            source_null('SOURCE_OLD_TOTAL_COST_NOT_POSITIVE')
        return (val(field)-old)/old
    current,old=val(field),val(field,lag)
    if suffix.endswith('a'):
        scale=val('assets')
        if base in MODE3_CHANGE:
            return divide(current-old,scale,True)
        if scale<=0:
            source_null('SOURCE_CURRENT_ASSET_NOT_POSITIVE')
        return (current-old)/scale
    if old<=0:
        source_null('SOURCE_LAG_FLOW_NOT_POSITIVE')
    return (current-old)/old


def quarter_signature(label, month):
    try:
        year, q = label.split('-Q')
        quarter = int(q)
        year = int(year)
    except (AttributeError,ValueError):
        return None
    if quarter not in (1,2,3,4):
        return None
    return 4*year+quarter,(month+3*(4-quarter))%12,quarter


def quarter_window(axis,end):
    """Keep the last four observed quarter reports; check exact calendar and fiscal continuity."""
    observed=sorted((i for i in axis if i<=end))[-4:]
    signatures=[]
    for i in observed:
        _,versions=axis[i]
        bound=[r for r in versions if r.state==temporal.BOUND]
        labels={r.f['fiscalperiod'] for r in bound or versions}
        signatures.append(quarter_signature(next(iter(labels)),i) if len(labels)==1 else None)
    if len(observed)!=4 or any(q is None for q in signatures):
        return observed,False,None,False
    ordinal,fye,last_quarter=signatures[-1]
    labels_agree=all(sig[:2]==(ordinal-3+n,fye) for n,sig in enumerate(signatures))
    calendar_agrees=observed==[end-9,end-6,end-3,end]
    return observed,labels_agree and calendar_agrees,last_quarter,labels_agree and not calendar_agrees


def annualized(cells, valid, fiscal_quarter):
    leaves=tuple(leaf for cell in cells for leaf in cell.leaves)
    if not valid:
        return Field(None,'CACHE_STRICT_FOUR_QUARTER_WINDOW_ABSENT',leaves)
    bad=[cell.state for cell in cells if cell.state not in (KNOWN,NULL)]
    if bad:
        return Field(None,bad[0],leaves)
    if any(cell.state==NULL for cell in cells):
        state='HELD_SOURCE_Q4_YTD_FALLBACK_UNBOUND' if fiscal_quarter==4 else NULL
        return Field(None,state,leaves)
    return Field(sum((cell.value for cell in cells),F(0)),KNOWN,leaves)


def eval_branch(name,spec,dim,axis,target,ref,score,sid,cache,windows,cadence):
    active=[m for m in axis if 4<=target-m<=18]
    if not active:
        return dict(raw=None,state='SOURCE_NULL',reason='NO_ACTIVE_DECLARED_REPORT',reportperiod=None,used=[],count=None)
    end=max(active)
    report,versions=axis[end]
    count=end-min(axis)+1
    anchor=ref.anchor(end+4)
    used=[dict(requested_field='ROW_MEMBERSHIP_ONLY',reportperiod=report.isoformat(),dimension=dim,
               source_ordinals=sorted(r.ordinal for r in versions),
               native_assumed_available_at=temporal.iso(min((r.clock for r in versions if r.state==temporal.BOUND),default=None)),
               model_anchor_next_session_close=anchor.isoformat())]
    aggregated=set(spec['strict_arq_aggregated_fields'])
    fallback_fields={'ebit','ebitda','ebt'}
    if name.startswith(('ocf_','cfoa_','fincf_','profit_cl','rd5_','dgp_','dsale_','sale_nwc')):
        fallback_fields|={'ncfo','ncff'}
    if name.startswith(('dbnetis_','eqnetis_','netis_','eqnpo_')):
        fallback_fields|={'ncfcommon','ncfdebt','ncfdiv'}

    def atom(field,month):
        rp,rows=axis[month]
        key=dim,rp,field
        if key not in cache:
            cache[key]=temporal.chosen(rows,field,dim,rp,score,ref,sid)
        return cache[key]

    def get(field,lag,role):
        slot=end-lag
        if slot not in axis:
            held('CACHE_EXACT_REPORT_MONTH_ABSENT_'+str(lag))
        is_flow=dim=='ARQ' and field in aggregated and role!='single_raw'
        if is_flow:
            if slot not in windows:
                windows[slot]=quarter_window(axis,slot)
            slots,contiguous,q,calendar_conflict=windows[slot]
            if calendar_conflict:
                cadence.add((sid,axis[slot][0].isoformat()))
            cell=annualized([atom(field,m) for m in slots],contiguous,q)
        else:
            cell=atom(field,slot)
        used.extend(dict(leaf,requested_field=field,requested_calendar_lag=lag,
                         requested_role=role,strict4q=is_flow) for leaf in cell.leaves)
        if cell.state==NULL and field in fallback_fields:
            held('HELD_UNBOUND_NATIVE_DIRECT_HELPER_ALTERNATIVE_'+field)
        amount=temporal.value_for_role(cell,field,'raw' if role=='single_raw' else role)
        if field=='revenue' and role!='single_raw' and amount<0:
            held('HELD_NEGATIVE_SALE_UNBOUND_REVT_ALTERNATIVE')
        return amount

    try:
        raw=arithmetic(name,dim,count,get)
        state,reason='FINITE','VALUE'
    except Missing as e:
        raw,state,reason=None,e.state,e.reason
    if any(t>score for t in temporal.clocks(used)):
        raw,state,reason=None,'HELD','REQUIRED_EFFECTIVE_CLOCK_AFTER_SIGNAL'
    return dict(raw=raw,state=state,reason=reason,reportperiod=report.isoformat(),used=used,count=count)
