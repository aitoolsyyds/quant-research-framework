"""Independent calculation from a complete own-month prepared supply packet."""
from bisect import bisect_left
from dataclasses import dataclass
from datetime import date, datetime
from fractions import Fraction
import math

REV = 'OSAP:2026.10:MomRev'
VOL = 'OSAP:2026.10:MomVol'
SOURCES = REV, VOL
SHORT = 'MomRev_Q5_short'
LONG = 'MomRev_Q5_long'
DECILE = 'MomVol_Q10_short'
VOLUME = 'MomVol_Q3_meanvol6_min5'
WINDOWS = {SHORT: ('price_index', range(31,37), 5),
           LONG: ('price_index', range(25), 5),
           DECILE: ('price_index', range(31,37), 10),
           VOLUME: ('monthly_volume', range(32,38), 3)}
UNITS = {'price_index':'VENDOR_ADJUSTED_PRICE_INDEX',
         'monthly_volume':'SNAPSHOT_SPLIT_SHARES_MONTHSUM'}
VALID_STATES = {'VALID', 'SOURCE_NULL', 'KNOWN_DOMAIN_INVALID', 'HELD'}


def need(ok, tag):
    if not ok:
        raise ValueError(tag)


def clock(x):
    t = datetime.fromisoformat(x)
    need(t.utcoffset() is not None, 'NAIVE_MODEL_CLOCK')
    return t


def model(x):
    return None if x is None else clock(x)


def ident_set(xs):
    need(isinstance(xs,list) and len(set(xs))==len(xs)
         and all(isinstance(x,str) and x for x in xs), 'UNIQUE_STRING_AXIS')
    return set(xs)


def cut(values, q):
    """Scalar right-closed source quantiles with linear binary64 interpolation."""
    known = sorted(v for v in values.values() if v is not None)
    if not known:
        return dict.fromkeys(values), []
    edges = []
    for i in range(q+1):
        # This is the named wire profile: linspace starts from its binary64 step,
        # with the documented nextafter for inexact q*p before computing edges.
        level = 1.0 if i==q else i*(1.0/q)
        if q*level != i:
            level = math.nextafter(level, 1.0)
        pos = (len(known)-1)*level
        index, frac = divmod(pos,1.0)
        lo = known[int(index)]
        hi = known[min(int(index)+1,len(known)-1)]
        edge = (lo+(hi-lo)*frac if frac<0.5 else hi-(hi-lo)*(1-frac))
        if not edges or edge!=edges[-1]:
            edges.append(edge)
    codes = {}
    for security, value in values.items():
        if value is None or len(edges)<2:
            codes[security]=None
        else:
            i = 1 if value==edges[0] else bisect_left(edges,value)
            codes[security]=i if 0<i<len(edges) else None
    return codes, edges


def volume_month(rows, sessions, ready, cutoff, *, census_complete):
    """Literal daily-to-month volume witness for preparation fixtures."""
    dates = [r['date'] for r in rows]
    need(dates==sorted(set(dates)) and sessions==sorted(set(sessions)), 'NONUNIQUE_SESSION_AXIS')
    need(all(r['available_at'] is r['published_at'] is None for r in rows), 'ACTUAL_CLOCK_MUST_BE_UNKNOWN')
    need(all(d in sessions for d in dates), 'DAILY_LEAF_OUTSIDE_MONTH_SESSIONS')
    clocks = [model(r['assumed_available_at']) for r in rows]
    if not census_complete or any(t is None or t>cutoff for t in clocks):
        return 'HELD', None, None
    at = max([ready,*clocks])
    if dates!=sessions or any(type(r['volume']) not in (float,int)
                              or not math.isfinite(r['volume']) or r['volume']<0
                              or type(r['field_issue_mask']) is not int
                              or r['field_issue_mask'] & 784 for r in rows):
        return 'SOURCE_NULL', None, at
    return 'VALID', math.fsum(r['volume'] for r in rows), at


@dataclass
class Node:
    rank: dict
    cuts: list
    valid: int
    held: set
    missing: set
    at: datetime | None
    support: int


def node_ranks(label, roster, state, cells, months, ready, signal, reference_known):
    field, indices, quantile = WINDOWS[label]
    if state:
        return Node({}, [], 0, set(state), set(), None, 0)
    values, held, missing, used = {}, set(), set(), [reference_known]
    for security in roster:
        series = []
        for i in indices:
            row = cells.get((security,months[i],field))
            if row is None:
                held.add('UNSUPPLIED_REQUIRED_CELL:'+field)
                series.append(None)
                continue
            flag, at = row['state'], model(row['model_at'])
            if flag=='HELD' or at is None:
                held.add(row['reason'] if flag=='HELD' else 'UNKNOWN_INPUT_CLOCK:'+field)
                series.append(None)
            elif not ready[i]<=at<=signal:
                held.add('INPUT_OUTSIDE_OWN_NODE_MODEL_CLOCK:'+field)
                series.append(None)
            else:
                used.append(at)
                if flag=='VALID':
                    series.append(Fraction.from_float(float(row['value'])))
                else:
                    missing.add(row['reason'])
                    series.append(None)
        valid = [v for v in series if v is not None]
        value = None
        if field=='monthly_volume' and len(valid)>=5:
            value = sum(valid)/len(valid)
        if field=='price_index' and len(valid)==len(series):
            value = valid[-1]/valid[0]-1
        values[security] = float(value) if value is not None else None
    codes, edges = ({},[]) if held else cut(values, quantile)
    return Node(codes, edges, 0 if held else sum(v is not None for v in values.values()),
                held, missing, max(used), len(roster)*len(indices))


def ordinal(month):
    need(isinstance(month,str) and len(month)==6 and month.isascii() and month.isdigit()
         and 1<=int(month[4:])<=12,'MONTH_KEY')
    return int(month[:4])*12+int(month[4:])


def evaluate(packet):
    need(packet['version']=='OWN_MONTH_STRICT_SPLIT_PRICE_VOLUME_PREPARED_V1'
         and packet['origin'] in {'REAL_PREPARED','ARTIFICIAL'},'SUPPLY_VERSION_OR_ORIGIN')
    calendar = packet['calendar']
    months = [c['month'] for c in calendar]
    need(len(months)==38 and list(map(ordinal,months))==list(range(ordinal(months[-1])-37,ordinal(months[-1])+1)),
         'NO_COMPRESSED_MONTH_GRID')
    close = [clock(c['close_at']) for c in calendar]
    ready = [clock(c['input_ready_at']) for c in calendar]
    for i,c in enumerate(calendar):
        sessions=c['sessions']
        need(sessions and sessions==sorted(set(sessions)) and sessions[-1]==close[i].date().isoformat()
             and all(date.fromisoformat(d).strftime('%Y%m')==months[i] for d in sessions)
             and close[i]<ready[i] and (i==0 or ready[i-1]<=close[i]), 'MONTH_CLOSE_OR_READINESS')
    schedule, reference = packet['schedule'], packet['reference']
    signal, membership_clock = clock(schedule['signal_model_at']),clock(schedule['eligibility_model_at'])
    score_month = months[-1]
    need(schedule['month']==reference['month']==score_month and ready[-1]<=signal
         and close[-1]<=membership_clock<=signal, 'OWN_MONTH_CLOCKS')
    targets, roster = ident_set(schedule['output_ids']), ident_set(reference['members'])
    declared, unknown = ident_set(reference['expected_members']), ident_set(reference['unknown_candidates'])
    need(targets and roster<=declared and not roster&unknown, 'POOL_IDENTITIES')
    ref_clock=model(reference['known_at'])
    need(ref_clock is None or ref_clock>=close[-1], 'REFERENCE_BEFORE_CLOSE')
    blocked=set()
    if not reference['complete'] or not declared or roster!=declared or unknown:
        blocked.add('INCOMPLETE_OR_UNRESOLVED_MONTHLY_REFERENCE')
    if ref_clock is None or ref_clock>signal:
        blocked.add('REFERENCE_NOT_KNOWN_AT_OWN_RANK_CLOCK')
    cells = {}
    allowed = {(months[i],field) for field, indices,_ in WINDOWS.values() for i in indices}
    for row in packet['cells']:
        security, month, field = (row[k] for k in ('native','month','field'))
        key = security, month, field
        value, flag = row['value'],row['state']
        need(security in roster and (month,field) in allowed and key not in cells
             and row['unit']==UNITS[field] and flag in VALID_STATES, 'CELL_AXES_STATE_OR_UNIT')
        need((flag=='VALID' and type(value) in (float,int) and math.isfinite(value)
              and (value>0 or value==0 and field=='monthly_volume'))
             or (flag!='VALID' and value is None), 'TYPED_PRICE_OR_VOLUME')
        locators = [row[g] for g in ('source_locator','coverage_locator', 'reason')]
        need(all(isinstance(v,str) and v for v in locators), 'CELL_LOCATOR_OR_REASON')
        leaves=ident_set(row['leaves'])
        need((field!='price_index' or not leaves) and len(leaves)<=len(calendar[months.index(month)]['sessions']),
             'DAILY_VOLUME_LEAF_COUNT_OR_PRICE_LOCATOR')
        cells[key] = row
    counts = {}
    for row in packet['counts']:
        n,low,high = (row[k] for k in ('native','lower','upper'))
        need(n in targets and n not in counts and row['month']==score_month and row['locator']
             and all(x is None or type(x) is int and x>=0 for x in (low,high))
             and (low is None or high is None or low<=high), 'NATIVE_OBSERVATION_BOUNDS')
        counts[n]=row
    nodes = {label:node_ranks(label,sorted(roster),blocked,cells,months,ready,signal,ref_clock) for label in WINDOWS}
    result = []
    for source, ids in ((REV,(SHORT,LONG)), (VOL,(DECILE,VOLUME))):
        a,b = [nodes[x] for x in ids]
        for security in schedule['output_ids']:
            held, missing, used = a.held|b.held, a.missing|b.missing, [membership_clock]
            used += [x.at for x in (a,b) if x.at is not None]
            x,y = a.rank.get(security), b.rank.get(security)
            value = None
            count = counts.get(security) if source==VOL else None
            if source==REV:
                value = {(5,1):1.0,(1,5):0.0}.get((x,y))
            elif count is None or count['model_at'] is None:
                held.add('OBSERVED_MONTH_COUNT_CLOCK_OR_PROOF_UNKNOWN')
            else:
                at=clock(count['model_at'])
                if at>signal:
                    held.add('OBSERVED_MONTH_COUNT_OUTSIDE_OWN_NODE_CLOCK')
                else:
                    used.append(at)
                    if count['lower'] is not None and count['lower']>=24:
                        value=float(x) if x is not None and y==3 else None
                    elif count['upper'] is not None and count['upper']<24:
                        missing.add('OBSERVED_MONTH_COUNT_UPPER_BELOW24')
                    else:
                        held.add('OBSERVED_MONTH_COUNT24_UNRESOLVED')
            status = 'HELD' if held else 'SOURCE_NULL' if value is None else 'FINITE'
            reasons = held or (missing|{'UNDEFINED_OR_NOT_IN_REQUIRED_GROUP'} if value is None else set())
            result.append(dict(source=source,native=security,status=status,raw=None if held else value,
                reasons=sorted(reasons),signal_model_at=schedule['signal_model_at'],
                latest_input_available_at=max(used).isoformat(),rank_nodes=list(ids),codes=[x,y],
                actual_available_at=None,actual_published_at=None,count_locator=count['locator'] if count else None))
    return result,nodes
