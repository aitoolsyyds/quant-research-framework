"""01 historical-only receiver. Never translate diagnostic scope into ranking rights."""
from datetime import datetime,timezone
from pathlib import Path
from contextlib import nullcontext
import re
import universe,historical_risk,clocks,receipt as r,read_guard,rules

# Independent 01 review pins, never taken from request parameters or publisher data.
# No historical signal has received approval. Reviewed mapping lives in Framework only.
APPROVED={}
HERE=Path(__file__).resolve().parent
PURPOSE='historical_research'
SCOPE={'Framework/01-scope-v1.md':'7e4d4c9d53c273c3e95dece92952bbd9590350e05e3a9d12581205b122494fe6',
       'Data/02-scope-v1.md':'cfa2d3e1a4adfde5d2b3ae73da5845a87e02d6c7da9366e0bf34e8403518d0ec'}
def ensure(test):
    if not test:raise ValueError('historical evidence mismatch')

def pinned(path,key):
    ensure(re.fullmatch('[0-9a-f]{64}',key) and '..' not in Path(path).parts)
    data=r.raw_file(r.ROOT,path,64*1024*1024)
    ensure(r.sha(data)==key)
    return data

def utcnow():
    return datetime.now(timezone.utc)

def allowed(record):
    return rules.when(record['from'])<=utcnow()<rules.when(record['until'])

def load(line,rule):
    key=APPROVED[(line,rule)]
    review=r.parse(pinned('Framework/reviews/'+key+'.json',key))
    ensure(set(review)==set('line rule purpose batch publisher packet owners basis actual_available completed from until'.split()))
    ensure((review['line'],review['rule'],review['purpose'])==(line,rule,PURPOSE) and allowed(review))
    ensure(review['basis']==rules.formula.BASIS[rule])
    for path,sha in SCOPE.items():pinned(path,sha)
    # Pin 02 pointer, manifest, rights, originals and independent counter-receipt.
    # No upstream field names or dynamic paths supplied by the UI.
    sources=review['publisher']
    ensure(set(sources)=={'pointer','manifest','rights','counter','originals'} and sources['originals'])
    refs=[sources[k] for k in ('pointer','manifest','rights','counter')]+sources['originals']
    ensure(len(set(v['path'] for v in refs))==len(refs))
    docs={}
    for item in refs:
        ensure(set(item)=={'path','sha256'} and item['path'].startswith('Data/'))
        if item in refs[:4]:docs[item['path']]=pinned(item['path'],item['sha256'])
    ensure(re.fullmatch('[A-Za-z0-9_-]{1,128}',review['batch']))
    packet=r.parse(pinned('Framework/reviews/'+review['packet']+'.json',review['packet']))
    ensure(packet['line']==line and packet['snapshot']==review['batch'] and packet['observed'][:4] in {str(y) for y in range(2015,2021)})
    ensure({row['id']:r.sha(rules.canon(row)) for row in packet['rows']}==review['owners'])
    ensure(set(packet['ids'])==set(review['owners']))
    # Historical simulated decision time and present-day permission are independent.
    cut,signal,action,expires=[rules.when(packet[k]) for k in ('cutoff','signal','action','expires')]
    available,done=[rules.when(review[k]) for k in ('actual_available','completed')]
    ensure(available<=cut<=signal<=done<action<expires)
    for row in packet['rows']:
        fields=row['window'] if 'window' in row else [row['filing']]
        ensure(max([rules.when(row['received']),rules.when(row['membership']['available'])]+
                   [rules.when(f['available']) for f in fields])<=available)
    scope=universe.verify(review,packet,docs,utcnow())
    for item in sources['originals']:pinned(item['path'],item['sha256'])
    return review,packet,key,scope

def screen(line,rule):
    """Read one line independently. No user positions, no persistence or current route."""
    failure=dict(current=False,rows=[],hold={},candidate_count=None,selection='unavailable')
    if (line,rule) not in APPROVED:return dict(failure,reason='缺独立历史排名用途回执')
    try:
        with (read_guard.capture() if read_guard.active.get() is None else nullcontext()),r.shared():
            review,packet,key,scope=load(line,rule)
            source=Path(rules._percentiles.__code__.co_filename).resolve()
            ensure(r.sha(r.raw_file(source.parent,source.name))=='5c23bc5617af0c559f11d9ba2a4e9917690a0af1b4b59c05d2f429d683b90589')
            receipt=dict(purpose=PURPOSE,enabled=True,rule=rule,sha256=r.sha(rules.canon(packet)),review=key)
            result=rules._evaluate(packet,rule,receipt,review['completed'],())
            ensure(result.get('status') in ('历史研究候选 · 未独立验效','无候选') and not result['current'])
            historical_risk.attach(result,packet,key,pinned,allowed)
            read_guard.verify()
            ensure(APPROVED.get((line,rule))==key and allowed(review))
            period={k:review[k] for k in ('from','until')}
            read_guard.retain(lambda:APPROVED.get((line,rule))==key and allowed(period))
            return dict(result,selection='historical' if result['rows'] else 'historical_empty',
                        display_until=review['until'],candidate_count=len(result['rows']),universe=scope,batch=review['batch'],review=key,
                        observed=packet['observed'],cutoff=packet['cutoff'],lock=packet['signal'],
                        completed=review['completed'],action=packet['action'],expires=packet['expires'])
    except (KeyError,OSError,ArithmeticError,IndexError,TypeError,AttributeError,ValueError):
        return dict(failure,reason='历史排名依据失效、缺件或冲突')


# First two are the preregistered methods. Alternatives never fill primary gaps.
METHODS={'long':('long','momentum_12_1'),'short':('short','roc10_trend'),
         'long_quality':('long','gross_profit_assets'),'short_reversal':('short','roc10_reversal')}

def manual():
    return {key:dict(screen(line,rule),line=line,rule=rule) for key,(line,rule) in METHODS.items()}

def metadata(items):
    return {line:dict(selection=item['selection'],review=item.get('review'),version=item.get('version'),
                      output=r.sha(rules.canon(item))) for line,item in items.items()}
