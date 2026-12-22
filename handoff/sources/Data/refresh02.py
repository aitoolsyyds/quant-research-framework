"""Manual or in-process isolated validation only. Never creates timers or obtains new data."""
from handoff import *
from prepare import build, et
from verify_01 import EXPECTED, verify
from datetime import timedelta
from collections import Counter
import argparse, re

def check_business(m,payload,asof):
    require(asof.utcoffset() is not None,'timezone required')
    require(set(payload)=={'long.json','short.json','scope.json'} and {k:sha(v) for k,v in payload.items()}==m['files'],'unexpected fields')
    require(m['quality']=='C' and m['current_as_of'] is None and m['current'] is False and m['signal_available_at'] is None,'historical only')
    require(m['historical_eligibility']=='unverified' and m['real_data'] is True and m['withdrawn_at'] is None,'eligibility or revocation')
    require(m['status']=='diagnostic_only' and m['allowed_uses']==['historical_clock','coverage_diagnostics'] and not any(m['permissions'].values()),'permissions')
    scope=json.loads(payload['scope.json'])
    require(scope['coverage_only'] is True and scope['expiration']=='historical_only' and not any(scope['scopes'].values()),'purpose')
    require(set(m['lines'])=={'long','short'},'line set')
    result={}
    for lane,rule,length in [('long','MOM12_1',12),('short','ROC10',11)]:
        s=m['lines'][lane]
        p=json.loads(payload[lane+'.json'])
        require(s['rule']==rule and p['line']==lane and s['observation']==p['observation'],'rule mapping')
        hist=s['input_sessions']
        require(len(hist)==length and sorted(set(hist))==hist and '2015-01-01'<=hist[0] and hist[-1]<=p['observation']<='2020-12-31','window or embargo')
        require(s['signal_available_at'] is None and s['status']=='blocked' and s['method_status']=='unvalidated' and not s['historical_picks'] and not s['current_picks'],'signal')
        a,b,c=[et(s[k]) for k in ('cutoff','action','expires')]
        require(p['observation']<=str(a.date()) and a<b<c and c.year<=2020 and all(x.isoformat()==s[k] for x,k in zip((a,b,c),('cutoff','action','expires'))),'time')
        keys=set()
        counts=Counter()
        gaps=Counter()
        for item in p['keys']:
            key=item['id_sha256']
            require(re.fullmatch('[0-9a-f]{64}',key) and key not in keys and item['eligible'] is False,'identity')
            keys.add(key)
            if item['scope']=='outside':
                require(item['reason']=='outside_original_pool','outside')
                counts['outside']+=1
                continue
            require(item['scope']=='observation' and item['input_screen']==(item['reason'] is None),'input state')
            gaps[item['reason'] or 'numeric_diagnostic_only']+=1
            counts['observed']+=1
            counts['single']+=int(item['input_screen'])
            counts['common']+=int(item['old_common_pool'])
            counts['single_only']+=int(item['input_screen'] and not item['old_common_pool'])
            counts['common_only']+=int(not item['input_screen'] and item['old_common_pool'])
            counts['classification_excluded']+=int(bool(item['class_block']))
            counts['venue_snapshot_only']+=int(item['identity_basis']=='LAST_VENUE_ONLY')
            counts['venue_issue']+=int(bool(item['venue_issue']))
        require(gaps==s['gaps'] and all(s['counts'][k]==v for k,v in counts.items()) and len(keys)==s['counts']['outside']+s['counts']['observed'],'denominator')
        result[lane]=dict(held='unknown',allowed=False,observation=s['observation'],expires=s['expires'],
             expired_plan=asof>=c,signal=None,keys=len(keys),gaps=dict(gaps),qualification='not_verified')
    return result

def compare(m,body,source,expected,summary):
    require(m['sources']==source.pins and m['lines']==summary,'inconsistent binding')
    for k,v in expected.items(): require(body[k]==v,'per-key mismatch '+k)
    require(set(body)==set(expected),'unexpected payload')
    return True

def regenerate():
    source,expected,summary=build()
    with locked(MVP,False):
        m=check_current(DATA,EXPECTED)
        release=DATA/'releases'/m['batch_id']
        body={k:check_path(release/k,release).read_bytes() for k in m['files']}
        info=check_business(m,body,datetime.now(timezone.utc))
        compare(m,body,source,expected,summary)
        require(all(v['expired_plan'] for v in info.values()),'historical expiry')
        entry=digest(DATA/'current.json')
    # Rebuild outside the shared lock. Pin the checked entry again and compare every byte.
    again=build()
    require(again[0].pins==source.pins and again[1]==body and again[2]==m['lines'],'non-reproducible')
    with locked(MVP,False):
        acceptance=verify()
        require(digest(DATA/'current.json')==entry,'pointer moved')
    return dict(schema='02-manual-recheck/1',batch_id=m['batch_id'],sha256=EXPECTED,entry=entry,
        same_bytes_twice=True,receiver_receipt=acceptance['receipt'],receiver_task=acceptance['task'],
        states=info,source_count=len(source.pins),lines=m['lines'],current=False,
        next='新数据必须另行定版并由 01 复核接收，当前仅历史覆盖与时钟。')

def save_evidence(folder,record):
    path=check_path(DATA/folder,DATA)
    path.mkdir(exist_ok=True)
    identity=sha(encode(record))
    event=check_path(path/(identity+'.json'),DATA)
    if not event.exists():
        try: put(event,encode(dict(record,recorded_utc=utc())))
        except FileExistsError: pass
    seen=json.loads(event.read_bytes())
    et(seen.pop('recorded_utc'))
    require(seen==record and sha(encode(seen))==event.stem,'evidence readback')
    return str(event.relative_to(DATA)),digest(event)
def main():
    storage()
    parser=argparse.ArgumentParser(description='Recheck this immutable developer version, without applying any new version.')
    parser.add_argument('--verify',action='store_true',required=True)
    parser.parse_args()
    code={k:digest(DATA/k) for k in ['handoff.py','prepare.py','verify_01.py','refresh02.py']}
    try:
        result=regenerate()
        outcome=dict(result,programs=code,status='verified_diagnostic_only')
    except Exception as exc:
        status=dict(status='blocked',code=type(exc).__name__,message=str(exc)[:200],programs=code,manifest_sha256=EXPECTED,current=False)
        print('FAILED',save_evidence('manual',status))
        raise
    print(outcome['status'],save_evidence('manual',outcome))
if __name__=='__main__':main()
