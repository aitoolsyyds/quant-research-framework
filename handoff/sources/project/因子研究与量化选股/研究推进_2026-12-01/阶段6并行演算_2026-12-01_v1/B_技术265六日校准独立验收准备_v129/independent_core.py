"""Independent C127 wire and fixed-profile literal comparisons."""
from datetime import date, datetime
from decimal import Decimal, localcontext
from fractions import Fraction
import gzip
from hashlib import sha256
import io
import json
import math
import re
import struct

PROFILE='C125_DAILY_B57_FIXED_SEEDS_REFERENCE_V1'
CODEC='C125_ORDERED_ATOM_RUNS_V1'
SEED='2018-01-02'
FIELDS=('open','high','low','close','closeadj','closeunadj','volume')
MASKS=dict(open=897,high=898,low=900,close=776,closeadj=800,closeunadj=832,volume=784)
KEYS=('native_security_id','date','source_namespace_id','source_row_id','original_row_group',
      'original_row_offset','field_issue_mask','assumed_available_at','published_at','available_at')
COLUMNS=KEYS+FIELDS+tuple(f+x for f in FIELDS for x in ('_purpose_quality_ready','_domain_ready'))
STATUS={'SOURCE_NULL','HELD','FINITE'}
SAMPLE=('TALIB::SMA','TALIB::EMA','TALIB::RSI')
EPS=Decimal('1e-12')

def need(x,why):
    if not x:
        raise ValueError(why)

def wire(x):
    return json.dumps(x,sort_keys=True,ensure_ascii=False,separators=(',',':'),allow_nan=False).encode()

def digest(x):
    return sha256(wire(x)).hexdigest()

def time(x):
    value=datetime.fromisoformat(x) if isinstance(x,str) else x
    need(isinstance(value,datetime) and value.utcoffset() is not None,'TIMEZONE_AWARE_CLOCK')
    return value

def pack_from_gzip(raw,cap):
    with gzip.GzipFile(fileobj=io.BytesIO(raw)) as stream:
        plain=stream.read(cap+1)
    need(len(plain)<=cap,'BOUNDED_ORDERED_CODEC_DECODE')
    return json.loads(plain)

def expand(pack,per_row_cap=200000):
    need(type(pack) is dict and set(pack)=={'codec','atoms','rows'} and pack['codec']==CODEC,'EXACT_CODEC')
    atoms=pack['atoms']
    need(type(atoms) is list and all(type(x) is str and x for x in atoms) and len(set(atoms))==len(atoms),
         'CANONICAL_UNIQUE_ATOM_DICTIONARY')
    need(type(pack['rows']) is list,'EXACT_ROW_CONTAINER')
    for compressed in pack['rows']:
        spans=compressed['dependency_locators']
        need(type(spans) is list,'EXACT_ORDERED_SPAN_CONTAINER')
        locs=[]
        for span in spans:
            need(type(span) is list and len(span)==2,'SPAN_PAIR')
            i,n=span
            need(type(i) is type(n) is int and 0<=i<len(atoms) and 0<n<=len(atoms)-i
                and len(locs)+n<=per_row_cap,'SPAN_BOUNDS')
            for offset in range(n):
                locs.append(atoms[i+offset])
        yield compressed|dict(dependency_locators=locs)

def tuple_key(row):
    return tuple(row[k] for k in ('period_id','security_id','source_id','component_id'))

def source_components(plan):
    catalog={r['source_id']:r for r in plan['sources']}
    need(len(catalog)==len(plan['sources'])==265 and sum(len(s['components']) for s in catalog.values())==316,
         'FIXED_265_SOURCE_316_COMPONENT_GRID')
    need(catalog['TALIB::STC']['prefix_seed_date']=='1997-12-31','ORIGINAL_FIXED_STC_DECLARATION')
    return catalog

def grid(native,days,catalog):
    return {(day,f'SHARADAR:{native}',s,c) for day in days for s,spec in catalog.items() for c in spec['components']}

def validate_grid(keys,expected):
    need(len(keys)==len(set(keys))==len(expected) and set(keys)==expected,'EXACT_COMPLETE_UNIQUE_OUTPUT_GRID')
    need(keys==sorted(keys),'CANONICAL_ROW_ORDER')

def scalar_check(row,spec):
    k=row['component_id']
    declared=spec.get('raw_kind',spec.get('scalar_kinds'))
    kind=declared[k] if isinstance(declared,dict) else declared
    kind='float64' if kind=='float' else kind
    status=row['status']; value=row['raw']
    correct=(type(value) is int if kind=='integer' else type(value) is float and math.isfinite(value))
    need(row['scalar_kind']==kind and row['parameters']==spec['parameters']
         and row['route_id']==spec['route_id'] and row['source_version']==spec['source_version']
         and row['project_version']==spec['project_version']
         and status in STATUS and (correct if status=='FINITE' else value is None),
         'EXACT_VERSION_PARAMETER_STATE_AND_SCALAR_KIND')

def verify_identity(row,native,appointment):
    obs=appointment['observation_session']
    need(row['period_id']==row['observation_endpoint']==obs and row['native_security_id']==native
         and row['security_id']==f'SHARADAR:{native}' and row['origin']=='REAL'
         and row['history_profile']==PROFILE and row['input_frequency']=='daily' and row['score_frequency']=='daily_observation'
         and row['actual_available_at'] is row['actual_published_at'] is row['score'] is None
         and time(row['signal_available_at'])==time(appointment['score_at'])
         and time(row['qualification_asof_at'])==time(appointment['qualification_asof_at']),
         'EXACT_OBSERVATION_NATIVE_PROFILE_AND_ACTUAL_NULL')
    latest=row['latest_input_available_at']
    need(latest is None or time(latest)<=time(row['signal_available_at']),'LATEST_CONSUMED_CLOCK_NOT_IN_FUTURE')

def verify_seed(row,spec,positions):
    seed=spec.get('prefix_seed_date')
    if seed is None:
        return
    info=row.get('seed_identity')
    need(isinstance(info,dict) and info['seed_date']==seed,'FIXED_SEED_IDENTITY')
    obs=row['period_id']
    if obs<seed:
        need(row['raw'] is None and row['status']=='SOURCE_NULL'
             and row['reason_codes']==['BEFORE_REGISTERED_SEED'] and not row['dependency_locators'],
             'DATES_BEFORE_REGISTERED_SEED_KEEP_NULL')
    else:
        need(info['seed_index']==0 and row['prefix_bars']==positions[obs]-positions[seed]+1,'FULL_DECLARED_PREFIX_NO_RESET')

def check_locators(row,coordinates,observed,session_clock,cache):
    obs=row['period_id']; score=time(row['signal_available_at'])
    latest_seen=None;locators=row['dependency_locators']
    for leaf in locators:
        if leaf not in cache:
            fields=leaf.split(':')
            need(len(fields)>=2 and fields[0]=='B54_REAL'
                 and fields[1] in {'P','ABSENT','OPEN_CACHE_GAP'},'EXACT_LOCATOR_NAMESPACE')
            kind=fields[1]
            if kind=='ABSENT':
                need(len(fields)==5 and fields[2]==str(row['native_security_id'])
                     and fields[4] in FIELDS and fields[3] in session_clock and fields[3] not in observed,
                     'EXACT_ABSENT_NATIVE_DATE_ROLE')
                day=fields[3]; clock=session_clock[day]
            else:
                end=6 if kind=='P' else 5
                need(len(fields)==end and all(z.isascii() and z.isdigit() for z in fields[2:5])
                     and (kind!='P' or fields[5] in FIELDS),'EXACT_PHYSICAL_COORDINATE_ROLE')
                key=tuple(map(int,fields[2:5]))
                need(key in coordinates,'CHECKPOINT_OWNS_ORIGINAL_PHYSICAL_COORDINATE')
                day,clock=coordinates[key]
            cache[leaf]=day,clock
        day,clock=cache[leaf]
        need(day<=obs,'DEPENDENCY_AFTER_OBSERVATION')
        if clock is not None and session_clock[day]<=clock<=score:
            latest_seen=clock if latest_seen is None else max(latest_seen,clock)
    latest=row['latest_input_available_at']
    need((time(latest) if latest is not None else None)==latest_seen,'EXACT_CONSUMED_MODEL_CLOCK_OVER_ORDERED_LEAVES')
    return len(locators)-len(set(locators))

def verify_checkpoint(table,manifest,native,target):
    import pyarrow as pa
    schema=pa.schema([('native_security_id',pa.int64()),('date',pa.date32()),('source_namespace_id',pa.uint8()),
        ('source_row_id',pa.int64()),('original_row_group',pa.int32()),('original_row_offset',pa.int64()),
        ('field_issue_mask',pa.uint16()),*((k,pa.timestamp('ns',tz='UTC')) for k in KEYS[-3:]),
        *((k,pa.float64()) for k in FIELDS),*((k,pa.bool_()) for k in COLUMNS[len(KEYS)+len(FIELDS):])])
    need(table.schema.equals(schema,check_metadata=False),'CHECKPOINT_EXACT_TYPED_SCHEMA')
    observed={}; coords={}; digest_rows=[]
    for item in table.to_pylist():
        day=item['date'].isoformat() if type(item['date']) is date else ''
        k=tuple(item[x] for x in ('original_row_group','original_row_offset','source_row_id'))
        need(item['native_security_id']==native and item['source_namespace_id']==1
             and target['start']<=day<=target['end'] and day not in observed and k not in coords
             and all(type(i) is int and i>=0 for i in k) and item['published_at'] is item['available_at'] is None,
             'EXACT_CHECKPOINT_SOURCE_NAMESPACE_DATE_COORDINATES')
        for f in FIELDS:
            v=item[f]
            domain=None if v is None else math.isfinite(v) and (v>=0 if f=='volume' else v>0)
            need(item[f+'_purpose_quality_ready'] is ((item['field_issue_mask']&MASKS[f])==0)
                 and item[f+'_domain_ready'] is domain,'EXACT_CHECKPOINT_PURPOSE_AND_DOMAIN_MASKS')
        observed[day]=item
        coords[k]=(day,time(item['assumed_available_at']) if item['assumed_available_at'] is not None else None)
        digest_rows.append([struct.pack('>d',v).hex() if isinstance(v,float)
                            else v.isoformat() if hasattr(v,'isoformat') else v
                            for v in (item[f] for f in COLUMNS)])
    h=sha256(json.dumps(digest_rows,separators=(',',':'),allow_nan=False).encode()).hexdigest()
    need(manifest['natives']==[dict(native=native,rows=len(observed),digest=h)],
         'EXACT_CHECKPOINT_FLOAT_BITS_AND_ORDERED_DIGEST')
    return observed,coords

def valid_close(day,rows,cutoff,ready):
    r=rows.get(day)
    if r is None:return 'SOURCE_NULL',None
    t=r['assumed_available_at']
    if t is None or not ready<=time(t)<=cutoff:return 'HELD',None
    v=r['close']
    if type(v) is not float or not math.isfinite(v) or v<=0 or r['field_issue_mask']&776:
        return 'SOURCE_NULL',None
    return 'FINITE',v

def window_result(kind,days,rows,clocks,cutoff):
    statuses=[]; prices=[]
    for d in days:
        state,v=valid_close(d,rows,cutoff,clocks[d])
        statuses.append(state)
        if state=='FINITE':prices.append(v)
    if 'HELD' in statuses:return 'HELD',None
    if 'SOURCE_NULL' in statuses or len(prices)<(15 if kind=='TALIB::RSI' else 30):
        return 'SOURCE_NULL',None
    if kind=='TALIB::SMA':
        need(len(prices)==30,'SMA30_EXACT_WINDOW')
        return 'FINITE',sum((Fraction.from_float(x) for x in prices),Fraction(0))/30
    with localcontext() as ctx:
        ctx.prec=90
        decimals=[Decimal.from_float(x) for x in prices]
        if kind=='TALIB::EMA':
            avg=sum(decimals[:30],Decimal(0))/30
            alpha=Decimal(2)/31
            for close in decimals[30:]:
                avg+=(close-avg)*alpha
            return 'FINITE',avg
        need(kind=='TALIB::RSI','KNOWN_INDEPENDENT_LITERAL')
        diffs=[b-a for a,b in zip(decimals,decimals[1:])]
        gain=sum((max(d,0) for d in diffs[:14]),Decimal(0))/14
        loss=sum((max(-d,0) for d in diffs[:14]),Decimal(0))/14
        for d in diffs[14:]:
            gain=(13*gain+max(d,0))/14
            loss=(13*loss+max(-d,0))/14
        return 'FINITE',(Decimal(50) if gain+loss==0 else (100*gain)/(gain+loss))

def expected_sample(kind,obs,dates,positions,rows,clocks,cutoff):
    i=positions[obs]
    if kind=='TALIB::SMA':
        need(i>=29,'SMA30_SESSION_PREHISTORY')
        return window_result(kind,dates[i-29:i+1],rows,clocks,cutoff)
    if obs<SEED:
        return 'SOURCE_NULL',None
    return window_result(kind,dates[positions[SEED]:i+1],rows,clocks,cutoff)

def within(v,x):
    if x is None:
        return v is None
    if type(v) is not float or not math.isfinite(v):
        return False
    with localcontext() as ctx:
        ctx.prec=90
        ex=(Decimal(x.numerator)/Decimal(x.denominator)) if isinstance(x,Fraction) else x
        return abs(Decimal.from_float(v)-ex)<=EPS+EPS*abs(ex)
