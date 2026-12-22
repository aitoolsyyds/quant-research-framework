"""C03. Separate historical display permission per ranking review and permanent ID."""
from decimal import Decimal,localcontext
from pathlib import Path
import read_guard,clocks,receipt,risk_window as risk,share_units as units

# Only independent counter-reviewed envelopes, never publisher or UI switches.
APPROVED={}
UNKNOWN='NATR14 未知 · 近20日拆股调整成交股数中位数未知 · 公司行动未知'
class Conflict(ValueError):pass

def check(condition):
    if not condition:raise ValueError('风险依据待核')

def price(value):
    check(type(value) is str and 0<len(value)<=96)
    n=Decimal(value)
    check(n.is_finite() and 0<n<10**18)
    return n

def compute(bars,row,packet,source_pins):
    cal=clocks.schedule()
    dates=risk.axis(cal,packet['observed'])
    cutoff=clocks.local(packet['cutoff'])
    overlap={b['day']:b for b in row.get('window',[])}
    check(type(bars) is list and bars and len(bars)<=len(dates))
    seen={}
    for b in bars:
        check(set(b)==set('id day version source public received available unit basis open high low close volume volume_unit action'.split()))
        d=b['day']
        check(d in cal and risk.SEED<=d<=packet['observed'] and d not in seen)
        check(b['id']==row['id'] and b['source'] in source_pins and type(b['version']) is str and b['version'].strip())
        check(cal[d][1]<=clocks.local(b['public'])<=clocks.local(b['received'])<=clocks.local(b['available'])<=cutoff)
        if d in overlap:
            ref=overlap[d]
            # Monthly closeadj is not comparable to split-only close.
            if (b['action']!='verified' or
                (b['volume_unit']==units.ADJUSTED and b['volume'] is not None and
                 units.shares(b['volume'],units.ADJUSTED)!=units.shares(ref['volume'],units.ADJUSTED)) or
                (packet['line']=='short' and b['basis']=='split' and b['unit']=='USD' and b['close'] is not None
                 and price(b['close'])!=Decimal(str(ref['adjusted'])))):
                raise Conflict('风险与排名公共字段冲突')
        seen[d]=b
    check(list(seen)==sorted(seen))
    full=list(seen)==dates and all(b['action']=='verified' for b in bars)
    text=UNKNOWN.split(' · ')
    if full:text[2]='公司行动已核至 '+dates[-1]
    try:
        tail=[seen[d] for d in dates[-20:]]
        check(all(b['volume_unit']==units.ADJUSTED and b['action']=='verified' for b in tail))
        median,zeros=units.median20([b['volume'] for b in tail],units.ADJUSTED)
        text[1]=f'近20日拆股调整成交股数中位数 {median:f} 股，零成交 {zeros} 日'
    except (KeyError,ArithmeticError,ValueError,TypeError):pass
    try:
        check(full and len(dates)>14 and receipt.sha(Path(risk.factors.__file__).read_bytes())==risk.PIN)
        with localcontext(risk.factors._CONTEXT):
            state=(0,Decimal(0),None)
            for b in bars:
                check(b['unit']=='USD' and b['basis']=='split')
                op,h,l,c=(price(b[k]) for k in ('open','high','low','close'))
                check(l<=op<=h and l<=c<=h)
                state=risk.factors._wilder(14,state,h,l,c)
            text[0]=f'NATR14 {100*state[1]/state[2]:.4f}%'
    except (ArithmeticError,ValueError,TypeError,OSError):pass
    return ' · '.join(text),max(clocks.local(b['available']) for b in bars).isoformat()

def attach(result,packet,review,pinned,allowed):
    by_id={r['id']:r for r in packet['rows']}
    visible={v['id']:v for v in result['rows']}
    for sid,row in by_id.items():
        # Inspect reviewed shared fields even below the cutoff without disclosing them.
        item=visible.get(sid)
        if item is None:
            if (review,sid) not in APPROVED:continue
            item=dict(id=sid,evidence=risk.key(row))
        item['risk']=UNKNOWN
        key=APPROVED.get((review,item['id']))
        if not key:continue
        try:
            doc=receipt.parse(pinned('Framework/reviews/'+key+'.json',key))
            check(set(doc)==set('review owner purpose formula from until originals rights pointer counter bars'.split()))
            check(doc['review']==review and doc['owner']==item['evidence'] and allowed(doc))
            check(doc['purpose']=='historical_risk_display' and doc['formula']==risk.VERSION)
            refs=[doc[k] for k in ('rights','pointer','counter')]+doc['originals']
            check(len(refs)>3 and len({v['path'] for v in refs})==len(refs))
            for v in refs:
                check(set(v)=={'path','sha256'} and v['path'].startswith('Data/'))
                pinned(v['path'],v['sha256'])
            text,at=compute(doc['bars'],by_id[item['id']],packet,{v['sha256'] for v in doc['originals']})
            check(allowed(doc) and APPROVED.get((review,item['id']))==key)
            period={k:doc[k] for k in ('from','until')}
            read_guard.retain(lambda pair=(review,sid),pin=key,period=period:
                              APPROVED.get(pair)==pin and allowed(period))
            item.update(risk=text,risk_review=key,risk_available=at,risk_until=period['until'])
        except Conflict:raise
        except (ArithmeticError,AttributeError,KeyError,TypeError,ValueError,OSError):continue
