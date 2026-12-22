"""Independent Age/FAM oracle. No A18 or D mathematical imports."""
from collections import Counter
from datetime import date,datetime,timezone
from fractions import Fraction as F
import bisect,math,re

AGE='PROJECT_NATIVE_FULL_VENDOR_OBSERVED_MONTH_AGE_CENSOR_AWARE_v2'
FAM='PROJECT_NASDAQ_VENDOR_OBSERVED_MONTH_AGE_NOMINAL_FILTER_MOM5_v1'
TARGET='2020-12'


def month(text):
    if not re.fullmatch(r'[0-9]{4}-(0[1-9]|1[0-2])',str(text)):raise ValueError('canonical YYYY-MM required')
    y,m=map(int,text.split('-'))
    if y==0:raise ValueError('year zero')
    return y*12+m-1


def q5(values):
    """Independent scalar reconstruction of declared Pandas/NumPy float edges.

    No dataframe qcut or producer helper is used to generate expected labels.
    Exact Fraction quantiles are separately returned as a mathematical diagnostic.
    """
    if any(isinstance(x,bool)or not isinstance(x,int)or x<1 for x in values):raise ValueError('positive integer observed counts required')
    if not values:return [],[],[]
    xs=sorted(map(float,values));edges=[];exact=[];n=len(xs)
    for j in range(6):
        p=j*(1./5)
        if 5*p!=j:p=math.nextafter(p,1.)
        if j==5:p=1.
        h=(n-1)*p;lo=math.floor(h);hi=min(lo+1,n-1);f=h-lo
        v=xs[lo]+(xs[hi]-xs[lo])*f if f<.5 else xs[hi]-(xs[hi]-xs[lo])*(1-f)
        if not edges or v!=edges[-1]:edges.append(v)
        pos=F(j*(n-1),5);l=pos.numerator//pos.denominator;u=min(l+1,n-1)
        e=F(int(xs[l]))+(pos-l)*(F(int(xs[u]))-F(int(xs[l])))
        if not exact or e!=exact[-1]:exact.append(e)
    labels=[]
    for v in values:
        i=bisect.bisect_left(edges,float(v))
        if edges and v==edges[0]:i=1
        labels.append(i if 0<i<len(edges) else None)
    return labels,edges,list(map(str,exact))


def locator(row):
    return {k:row[k]for k in ('input_part','input_part_sha256','v16_monthly_physical_ordinal','endpoint_source_row_id','previous_month_endpoint_source_row_id','endpoint_typed_bucket_physical_ordinal','assumed_available_at')if k in row}


class Census:
    """Complete monthly census streamed one bucket. Retain only target6month cells."""
    def __init__(self,targets,diagnostics=(107345,108317,108939),calendar_clock=None):
        self.targets=set(targets);self.needed=self.targets|set(diagnostics)
        self.current=None;self.count=0;self.origin=None;self.last_month=None
        self.seen=set();self.cells={};self.rows=0
        self.calendar_clock=calendar_clock

    def consume(self,row):
        sid=row['permaticker'];m=month(row['month'])
        if m>month(TARGET):raise ValueError('future monthly row')
        at=datetime.fromisoformat(str(row['assumed_available_at']))
        if at.tzinfo is None or at>datetime(2021,1,4,21,tzinfo=timezone.utc):raise ValueError('unknown or future assumed clock')
        if self.calendar_clock is not None and at!=self.calendar_clock(row['last_observed_date']):raise ValueError('not strict-next actual session clock')
        if row['first_observed_date'].strftime('%Y-%m')!=row['month']:raise ValueError('first observed date outside its actual month')
        if sid!=self.current:
            if sid in self.seen:raise ValueError('noncontiguous class or duplicate class across buckets')
            self.seen.add(sid);self.current=sid;self.count=0;self.last_month=None
            self.origin=row['first_observed_date']
        if self.last_month is not None and m<=self.last_month:raise ValueError('duplicate or unsorted observed month')
        self.count+=1;self.last_month=m;self.rows+=1
        n=row['vendor_observed_month_count']
        if isinstance(n,bool)or not isinstance(n,int)or n!=self.count:raise ValueError('observed count not exact source row census')
        if row['vendor_history_origin']!=self.origin:raise ValueError('vendor origin != first actual date')
        if row['vendor_left_censored']!=(self.origin==date(1997,12,31)):raise ValueError('censor/origin disagreement')
        if sid in self.needed and month(TARGET)-5<=m<=month(TARGET):
            key=sid,row['month']
            if key in self.cells:raise ValueError('duplicate retained key')
            self.cells[key]=dict(row,assumed_available_at=at.isoformat(),reconstructed_observed_count=self.count,reconstructed_vendor_origin=self.origin)


def calendar_clock_lookup(session_rows):
    """Caller supplies the explicitly pinned public calendar, no schedule guessing."""
    days=[];ats=[]
    for r in session_rows:
        day=str(r['session_date']);at=datetime.fromisoformat(str(r['close_at']))
        if at.tzinfo is None or(days and day<=days[-1]):raise ValueError('invalid calendar')
        days.append(day);ats.append(at)
    def next_at(day):
        day=str(day);j=bisect.bisect_left(days,day)
        if j==len(days)or days[j]!=day or j+1==len(days):raise ValueError('source date or next session outside pinned calendar')
        return ats[j+1]
    return next_at


def price_filter(r):
    if r is None:return 'NO_OBSERVED_MONTH'
    n=r['reconstructed_observed_count']
    if isinstance(n,bool)or not isinstance(n,int):return 'HELD_INVALID_COUNT'
    if n<12:return 'EXCLUDED_AGE_LT12'
    # The actual V16 table has no provider-NULL nominal disposition. None orNaN
    # cannot be promoted to SOURCE_NULL from the value alone.
    p=r['last_observed_closeunadj']
    if not r['nominal_price_quality_ready']or p is None or not math.isfinite(float(p)):
        return 'HELD_NOMINAL_UNKNOWN_OR_QUALITY'
    return 'PASS'if abs(p)>=5 else'EXCLUDED_ABS_NOMINAL_LT5'


def age_output(census,ids,*,tag='target',signal_at):
    out=[]
    for sid in ids:
        r=census.cells.get((sid,TARGET))
        x={'permaticker':sid,'month':TARGET,'scope_tag':tag,'project_version':AGE,'raw_value':None,'signal_available_at':signal_at,'input_refs':[]}
        if r is None:x['reason']='NO_OBSERVED_TARGET_MONTH'
        else:
            x.update(input_refs=[locator(r)],assumed_available_at=r['assumed_available_at'],model_ready_at=signal_at,vendor_origin=str(r['reconstructed_vendor_origin']),left_censored=r['vendor_left_censored'])
            if r['vendor_left_censored']:x['reason']='EXCLUDED_NATIVE_VENDOR_LEFT_BOUNDARY'
            else:x.update(raw_value=r['reconstructed_observed_count'],reason='FINITE_VENDOR_OBSERVED_MONTH_COUNT')
        out.append(x)
    return out


def fam_output(census,ids,*,signal_at):
    ids=list(ids);out=[];reference=[]
    pool_clock=max((r['assumed_available_at']for(sid,m),r in census.cells.items()if sid in ids and m==TARGET),default=None)
    for sid in ids:
        row=census.cells.get((sid,TARGET));s=price_filter(row)
        z={'permaticker':sid,'month':TARGET,'project_version':FAM,'raw_value':None,'exact_rational':None,'reason':s,'age':None if row is None else row['reconstructed_observed_count'],'age_quintile':None,'rank_reference_n':None,'signal_available_at':signal_at,'model_ready_at':signal_at,'pool_control_assumed_available_at':pool_clock,'endpoint_input_refs':[]if row is None else[locator(row)],'dependencies':[]}
        out.append(z)
        if s=='PASS':reference.append(z)
    if any(z['reason'].startswith('HELD')for z in out):
        for z in reference:z['reason']='HELD_INCOMPLETE_ENDPOINT_RANK_REFERENCE'
        return out,{'reference_state':'HELD_INCOMPLETE','full_pool_n':len(ids),'prefilter_pass_n':len(reference)}
    labels,edges,exact_edges=q5([z['age']for z in reference])
    for z,label in zip(reference,labels):
        z.update(age_quintile=label,rank_reference_n=len(reference))
        product=F(1);valid=True
        for lag in range(1,6):
            y,mo=divmod(month(TARGET)-lag,12);key=f'{y:04d}-{mo+1:02d}'
            r=census.cells.get((z['permaticker'],key));s=price_filter(r)
            ret=None
            if s=='PASS':
                status=r['monthly_return_status'];value=r['monthly_price_index_return_last_observed']
                if isinstance(status,bool)or not isinstance(status,int)or status not in range(7):s='HELD_UNKNOWN_MONTH_RETURN_ENUM'
                elif status==0 and value is not None and math.isfinite(float(value)) and float(value)>=-1 and not(r['endpoint_field_issue_mask']&800):ret=F.from_float(float(value));s='VALID_PRICE_INDEX_RETURN'
                elif status==0:s='HELD_VALID_RETURN_ENUM_VALUE_CONTRADICTION'
                elif value is not None:s='HELD_REJECTED_ENUM_NON_NULL_VALUE'
                else:s='DERIVED_UNUSABLE_RETURN_STATUS_'+str(status)
            if ret is None:valid=False
            else:product*=1+ret
            z['dependencies'].append({'month':key,'prefilter_or_return_state':s,'exact_float_return':str(ret)if ret is not None else None,'input_refs':[]if r is None else[locator(r)]})
        if label!=1:z['reason']='NOT_YOUNGEST_QUINTILE_OR_NO_BIN'
        elif not valid:z['reason']='LAG_MISSING_FILTERED_OR_UNKNOWN_RETURN'
        else:z.update(raw_value=float(product-1),exact_rational=str(product-1),reason='FINITE_PROJECT_MOMENTUM')
    return out,{'reference_state':'COMPLETE','full_pool_n':len(ids),'prefilter_pass_n':len(reference),'source_profile':'PANDAS_3_1_1_NUMPY_2_5_5_QCUT_LABELS_FALSE_DUPLICATES_DROP_v1','scalar_edges':edges,'exact_math_edges_diagnostic':exact_edges,'rank_before_final_finite':True}
