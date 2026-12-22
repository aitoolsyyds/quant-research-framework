"""Pre-compute literal scalar references directly from accepted cache cells."""
from datetime import date
from fractions import Fraction
import math

MASKS = {'close':776, 'open':897, 'high':898, 'low':900}
POLICY = dict(sma_n=30, absolute_tolerance=1e-12, relative_tolerance=1e-10,
              representation='exact Fraction of input float64 bits',
              sample='all40 SMA30; numeric-native first and last MOM10 ROC10 KMID OPEN59 DOJI',
              no_observations='retain null/held reference with explicit cell evidence')

def scalar(source, rows, calendar, signal, requirements, f):
    by = {r['date']:r for r in rows}
    cells, values = [], []
    for index, field in requirements:
        d = calendar[index]['date']
        row = by.get(date.fromisoformat(d))
        if row is None:
            cells.append(dict(date=d,field=field,state='NO_SOURCE_ROW',value_hex=None,locator=None,
                              model_clock=calendar[index]['ready_at']))
            continue
        v, t, mask = row[field],row['assumed_available_at'],row['field_issue_mask']
        why = ('UNKNOWN_CLOCK' if t is None else 'LATE_CLOCK' if t>signal else
               'SOURCE_NULL' if v is None else 'KNOWN_INVALID' if mask&MASKS[field] or not math.isfinite(v)
               or v<=0 else 'VALID')
        cells.append(dict(date=d,field=field,state=why,value_hex=None if v is None else v.hex(),
            locator=[row[k] for k in ('source_namespace_id','original_row_group','original_row_offset','source_row_id')],
            clock=None if t is None else t.isoformat(),field_issue_mask=mask))
        if why=='VALID':
            values.append(Fraction.from_float(v))
    x = f(values) if len(values)==len(cells) else None
    return dict(source_id=source, expected=None if x is None else [x.numerator,x.denominator],
                cells=cells,comparison='NUMERIC' if x is not None else 'NONFINITE')

def expectations(rows, calendar, signal, representative):
    ans=[scalar('TALIB::SMA',rows,calendar,signal,[(i,'close') for i in range(-30,0)],
                lambda x:sum(x,Fraction(0))/30)]
    if not representative:
        return ans
    r=[(-11,'close'),(-1,'close')]
    ans.append(scalar('TALIB::MOM',rows,calendar,signal,r,lambda x:x[1]-x[0]))
    ans.append(scalar('TALIB::ROC',rows,calendar,signal,r,lambda x:(x[1]/x[0]-1)*100))
    ans.append(scalar('QLIB::KMID',rows,calendar,signal,[(-1,'open'),(-1,'close')],lambda x:(x[1]-x[0])/x[0]))
    ans.append(scalar('QLIB::OPEN',rows,calendar,signal,[(-60,'open'),(-1,'close')],lambda x:x[0]/x[1]))
    doji=[(i,f) for i in range(-11,-1) for f in ('high','low')]+[(-1,'open'),(-1,'close')]
    ans.append(scalar('TALIB::CDLDOJI',rows,calendar,signal,doji,
                      lambda x:Fraction(100 if abs(x[-1]-x[-2])<=sum(x[i]-x[i+1] for i in range(0,20,2))/100 else 0)))
    return ans
