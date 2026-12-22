"""Isolated as-of freshness report. No current prices are parsed. The Nasdaq directory is a point observation only."""
from directory02 import parse, classify, URI
from prepare import *
from leaf02 import release,checked
from archive02 import RIGHTS,PLAN,permit,personal_checks
from collections import defaultdict
import zipfile
from email.utils import parsedate_to_datetime
import argparse
REC='f2169b9737f6805988b04d2228b4a0ec13488102709a7c8e746801312914fb43'
BASE='430c8072742f5b58420cc5879109a2cebbc0d876a3bf99907398ae8aa603030e'
PERSONAL='6a89842ae111920269e476ba9d5e971c1c45da226be166437a435feab43f5e35'
def rawmap(b):
    lines=b.decode('utf-8-sig').splitlines()
    return {f[0]:f[1:] for f in (s.split('|') for s in lines[1:-1])}
def bind(src):
    receipt=src.read(DATA/'directory'/(REC+'.json'),REC)
    policy=src.read(DATA/'directory-policy.json','cdbae0b0becb8538420db745fa4de83e480c875149f96949bb8fd7a6afbff8f6')
    src.pin(DATA/'directory02.py',receipt['program'])
    require(receipt['http_status']==200 and receipt['url']==URI==policy['source_url'] and not receipt['returns_read'],'directory source')
    require(receipt['snapshot']==receipt['sha256']+'.txt','file identity')
    data=src.pin(DATA/'directory'/receipt['snapshot'],receipt['sha256']).read_bytes()
    require(receipt['summary']==parse(data),'parse')
    received=et(receipt['received'])
    created=et(receipt['summary']['created_ny'])
    require(created<=parsedate_to_datetime(receipt['last_modified'])<=received and et(receipt['requested'])<received<=et(receipt['completed']),'observed clock')
    require(classify(receipt['summary'],received)==receipt['state'],'clock state')
    old=src.read(ADM/'20261216-watch-r3/收件.json',BASE)
    require(not old['formal'] and not old['returns_read'] and old['signal']=='2026-12-15','archived scope')
    for obj in old['pages'].values():
        # File SHA only. Post-2020 price and action rows stay opaque.
        src.pin(disk(obj['path']),obj['sha256'])
        src.pin(disk(obj['receipt']),obj['receipt_sha'])
        require(et(obj['received'])<received,'prior capture')
    prior=old['pages']['nasdaq']
    earlier=disk(prior['path']).read_bytes()
    require(parse(earlier)['created_ny']==prior['created'] and et(prior['created'])<et(prior['received'])<created,'reference date')
    before,after=rawmap(earlier),rawmap(data)
    overlap=set(before).intersection(after)
    changed=sorted(k for k in overlap if before[k]!=after[k])
    delta=dict(new=len(set(after)-set(before)),absent=len(set(before)-set(after)),
               same_symbol_changed=len(changed),unchanged=len(overlap)-len(changed),
               digest=sha(encode(dict(new=sorted(set(after)-set(before)),absent=sorted(set(before)-set(after)),changed=changed))))
    require(len(before)+delta['new']-delta['absent']==len(after) and len(overlap)==delta['unchanged']+delta['same_symbol_changed'],'delta')
    return receipt,old,before,after,delta
def classify_rows(old,before,after,records):
    symbolmap=defaultdict(list)
    path=disk(old['pages']['tickers']['path'])
    with zipfile.ZipFile(path) as z:
        require(z.namelist()==['tickers.csv'],'security master archive')
        with z.open('tickers.csv') as raw:
            for v in csv.DictReader(io.TextIOWrapper(raw,encoding='utf-8-sig')):
                if v['table']=='stocks' and v['exchange']=='NASDAQ' and v['isdelisted']=='N' and v['ticker'] in after:
                    symbolmap[v['ticker']].append((v['permaticker'],v['category'],v['currency']))
    states=Counter()
    keys=Counter()
    names=[]
    examples=[]
    for sym,parts in after.items():
        name,category,test,flag,lot,etf,nextshares=parts
        if test=='Y':state='test_issue'
        elif etf=='Y' or nextshares=='Y':state='etf_or_nextshares'
        elif not name.endswith(' - Common Stock'):state='other_class_or_name_requires_review'
        elif flag!='N':state='explicit_name_status_review'
        else:
            state='name_only_status_N'
            names.append(sym)
            matches=symbolmap[sym]
            if sym not in before:why='added_since_master'
            elif before[sym]!=parts:why='directory_details_changed'
            elif len(matches)!=1:why='stale_master_missing_or_conflicting'
            elif not matches[0][0] or matches[0][1]!='Domestic Common Stock' or matches[0][2]!='USD':why='vintage_or_unit_mismatch'
            else:why='consistent_with_prior_master_only'
            keys[why]+=1
            if sym in records:
                row=records[sym]
                require(why=='consistent_with_prior_master_only' and sha(matches[0][0].encode())==row['permanent_vendor_key_sha256'],'pair changed')
                examples.append(dict(symbol=sym,sec_original=row['sec_reference'],status=why,
                    symbol_unchanged=True,official_name_common_stock=True,prior_master_match=True,
                    exchange_at_snapshot='XNAS',continuous=False,verified_current_identity=False))
        states[state]+=1
    require(sum(states.values())==len(after) and sum(keys.values())==len(names),'directory denominator')
    require(sorted(v['symbol'] for v in examples)==sorted(records),'scope change')
    return dict(exclusive_counts=dict(states),subset_counts=dict(keys),reference_pair=sorted(examples,key=lambda v:v['symbol']),
            subset_key_sha256=sha(encode(sorted(names))),not_a_universe=True)
def schedule(src,received,old):
    meta=src.read(W/'224-calendar.json','e31585b9646100b80afce83153b07e877771f74aac27d79a3bab1afe0b393d14')
    src.pin(CALENDAR,meta['calendar'])
    sessions={}
    with gzip.open(CALENDAR,'rt',encoding='utf-8-sig') as fp:
        for v in csv.DictReader(fp):
            day=v['session_date']
            if '2026-11-01'<=day<='2026-12-31':sessions[day]=(et(v['open']),et(v['close']))
    days=sorted(sessions)
    done=[k for k in days if sessions[k][1]<received]
    require(done and old['signal'] in done and list(sessions)==days,'calendar')
    files=sorted(k for k in old['pages'] if k in days)
    require(files[-1]==old['signal'] and files==days[days.index(files[0]):days.index(files[-1])+1],'archive days')
    missed=[k for k in done if k>files[-1]]
    i=days.index(files[-1])
    frozen=sessions[days[i+1]][1]+timedelta(seconds=1)
    expiry=sessions[days[i+3]][0]
    require(frozen==et(old['cutoff']) and expiry<received and missed,'review if fresh')
    return dict(calendar='XNAS schedule alias, data receipt at evaluation only',last_archived_observation=files[-1],
        last_observed_session_close=done[-1],unseen_sessions_since_archive=missed,
        last_archived_lock=frozen.isoformat(),last_archived_expiry=expiry.isoformat(),
        evidence='prior 11 daily metadata receipts and manifest digests only',previous_actual_signal=None,now='stale')
def build():
    personal_checks()
    src=Sources()
    for k in ('fresh02.py','prepare.py','archive02.py','source02.py','refresh02.py','verify_01.py'):src.code(k)
    grant=src.read(DATA/'entitlement-personal.json',RIGHTS)
    plan=src.read(DATA/'personal-scope.json',PLAN)
    permit(plan,grant)
    with locked(MVP,False):
        p=checked('personal',PERSONAL,False)
        entry=src.read(DATA/'personal/current.json','cd3fc8fd378a5fd7d508b941d258f4381b14dfb506d64706e3363cbe188d7f1e')
        file=src.pin(DATA/'personal'/entry['manifest'],PERSONAL)
        check=src.read(file.with_name('checks.json'),p['files']['checks.json'])
        pair={r['symbol']:r for r in check['records']}
        require(sorted(pair)==plan['scope'],'personal sample')
    receipt,old,before,after,delta=bind(src)
    d=classify_rows(old,before,after,pair)
    market=schedule(src,et(receipt['received']),old)
    out=dict(schema='asof-metadata/1',recorded_as_of=receipt['received'],directory=receipt['summary'],directory_current_only_when_observed=True,
      official_source=receipt['url'],captured=receipt['received'],public_first_at=None,feed_usable_by=None,
      preceding_directory=old['pages']['nasdaq']['created'],prior_total=len(before),directory_transition=delta,classification=d,
      price_receipt=market,prior_master_received=old['pages']['tickers']['received'],prior_actions_received=old['pages']['actions']['received'],
      historical_inference=False,post2020_price_rows_read=False,outcomes_read=False,
      lines={k:dict(current=False,signal_available_at=None,known_eligible=None,candidate_count=None,hold='unknown',exit='unknown',
                    reason=['stale_or_incomplete_price_window','current_master_and_events_missing','eligibility_not_confirmed','timing_not_proven']) for k in ['long','short']},
      scope='directory snapshot and receipt metadata only',next_check='recheck identity, quote and action receipts as one window under the then-current permission')
    return src,{'freshness.json':encode(out)},out
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--publish-initial',action='store_true')
    args=parser.parse_args()
    values=build()
    if args.publish_initial:print(release('current_check',*values))
    else:print(values[2]['price_receipt'],values[2]['classification']['exclusive_counts'],values[2]['classification']['subset_counts'])
