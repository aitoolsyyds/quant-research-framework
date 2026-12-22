"""Time-stamped directory and receipt metadata. No quote/return CSV parsing."""
from collections import Counter,defaultdict
from datetime import datetime,timedelta,timezone
import csv,io,gzip,zipfile
from clocks import local,NY
import coverage02,receipt as r
from personal import ensure,digest_rows
PATH='Data/current_check/current.json'
ENTRY='8cb9936e6b32b782ebb3af680ff421766db866d35b0c119aefec394b907daf3e'

def directory(raw,stamp):
    lines=raw.decode('utf-8-sig').splitlines()
    created=datetime.strptime(lines[-1].split('|')[0],'File Creation Time: %m%d%Y%H:%M').replace(tzinfo=NY)
    ensure(created==local(stamp),'created')
    entries=list(csv.DictReader(lines[:-1],delimiter='|'))
    records={x['Symbol']:x for x in entries}
    ensure(len(records)==len(entries) and all(records),'directory duplicate')
    return records

def compare(old,new,summary):
    diff=dict(new=sorted(new.keys()-old.keys()),absent=sorted(old.keys()-new.keys()),
              changed=sorted(k for k in old.keys()&new.keys() if old[k]!=new[k]))
    delta=dict(new=len(diff['new']),absent=len(diff['absent']),same_symbol_changed=len(diff['changed']),
               unchanged=len(new)-len(diff['new'])-len(diff['changed']),digest=digest_rows(diff))
    ensure(delta==summary['directory_transition'] and len(old)==summary['prior_total'] and
           len(new)==summary['directory']['listed_rows'],'directory attribution')
    states=Counter()
    needs=[]
    for sym,x in new.items():
        if x['Test Issue']=='Y':k='test_issue'
        elif 'Y' in (x['ETF'],x['NextShares']):k='etf_or_nextshares'
        elif not x['Security Name'].endswith(' - Common Stock'):k='other_class_or_name_requires_review'
        elif x['Financial Status']!='N':k='explicit_name_status_review'
        else:
            k='name_only_status_N'
            needs.append(sym)
        states[k]+=1
    ensure(states==summary['classification']['exclusive_counts'],'classes')
    return needs

def reconcile(s,refs,manifest):
    def find(suffix):
        [f]=[f for k,(f,_) in refs.items() if k.endswith(suffix)]
        return f
    def obj(end):return r.parse(find(end).read_bytes())
    capture=local(s['captured'])
    ensure(capture<=datetime.now(timezone.utc) and s['captured']==s['recorded_as_of'],'clock')
    ensure(s['directory_current_only_when_observed'] and not s['directory']['proves_ordinary_stock_eligibility']
           and not s['historical_inference'] and not s['outcomes_read'] and not s['post2020_price_rows_read'],'scope')
    ensure(s['feed_usable_by'] is None and s['public_first_at'] is None and s['classification']['not_a_universe'],'PIT')
    receipt=obj('fb43.json')
    ensure(receipt['received']==s['captured'] and not receipt['permission_for_selection'] and
           local(s['directory']['created_ny'])<=capture and receipt['summary']==s['directory'],'receipt')
    raw=find(receipt['snapshot']).read_bytes()
    ensure(r.sha(raw)==receipt['sha256'],'directory hash')
    new=directory(raw,s['directory']['created_ny'])
    old=directory(find('/nasdaqlisted.txt').read_bytes(),s['preceding_directory'])
    needs=compare(old,new,s)
    matches=defaultdict(list)
    with zipfile.ZipFile(find('/tickers.zip')) as archive,archive.open('tickers.csv') as file:
        for row in csv.DictReader(io.TextIOWrapper(file,encoding='utf-8-sig')):
            if (row['table'],row['exchange'],row['isdelisted'])==('stocks','NASDAQ','N'):
                matches[row['ticker']].append(row)
    reasons=Counter()
    for sym in needs:
        candidates=matches[sym]
        if sym not in old:k='added_since_master'
        elif old[sym]!=new[sym]:k='directory_details_changed'
        elif len(candidates)!=1:k='stale_master_missing_or_conflicting'
        elif not candidates[0]['permaticker'] or candidates[0]['category']!='Domestic Common Stock' or candidates[0]['currency']!='USD':k='vintage_or_unit_mismatch'
        else:k='consistent_with_prior_master_only'
        reasons[k]+=1
    ensure(reasons==s['classification']['subset_counts'],'prior master')
    meta=s['price_receipt']
    sessions={}
    with gzip.open(find('XNAS_alias_schedule_1971_2026.csv.gz'),'rt') as stream:
        for x in csv.DictReader(stream):
            if x['session_date'].startswith('2026-'):
                sessions[x['session_date']]=(local(x['open']),local(x['close']))
    dates=sorted(sessions)
    archived=[]
    for name in refs:
        if name.endswith('.csv.json'):
            item=r.parse(refs[name][0].read_bytes())
            ensure(item['sha256']==manifest['sources']['results/'+item['path'].split('/计算结果/',1)[1]] and local(item['received'])<=capture and
                   name.endswith(item['asset']+'.csv.json'),'daily metadata')
            archived.append(item['asset'])
    archived.sort()
    end=dates.index(archived[-1])
    ensure(archived==dates[end-10:end+1] and archived[-1]==meta['last_archived_observation'],'archived window')
    missing=[d for d in dates[end+1:] if sessions[d][1]<capture]
    ensure(missing and missing==meta['unseen_sessions_since_archive'] and missing[-1]==meta['last_observed_session_close'],'missing days')
    ensure(sessions[dates[end+1]][1]+timedelta(seconds=1)==local(meta['last_archived_lock']) and
           sessions[dates[end+3]][0]==local(meta['last_archived_expiry'])<capture and meta['now']=='stale','expiry')
    ensure(set(s['lines'])=={'long','short'},'lines')
    for row in s['lines'].values():
        ensure(row['current'] is False and row['candidate_count'] is row['signal_available_at'] is row['known_eligible'] is None
               and row['hold']==row['exit']=='unknown','decision')
    return dict(captured=s['captured'],created=s['directory']['created_ny'],preceding=s['preceding_directory'],
            total=len(new),counts=s['classification']['exclusive_counts'],prior_matches=reasons['consistent_with_prior_master_only'],
            transition=s['directory_transition'],missing=missing,last=archived[-1],expiry=meta['last_archived_expiry'],
            master=s['prior_master_received'],actions=s['prior_actions_received'],lines=s['lines'])

def read(cache):
    try:
        ptr=r.raw_file(r.ROOT,PATH)
        if r.sha(ptr)!=ENTRY:return dict(state='unreviewed')
        p=r.parse(ptr)
        folder='Data/current_check/'+p['manifest'].rsplit('/',1)[0]+'/'
        def load(name,pin):
            raw=r.raw_file(r.ROOT,folder+name)
            ensure(r.sha(raw)==pin,'payload')
            return r.parse(raw)
        m=load('manifest.json',p['sha256'])
        ensure(m['batch_id']==p['batch_id'] and not any(m['permissions'].values()) and m['allowed_uses']==['freshness_diagnostics'],'scope')
        refs={k:coverage02.source(k,v,cache) for k,v in m['sources'].items()}
        s=load('freshness.json',m['files']['freshness.json'])
        ensure(s==m['summary'],'summary')
        status=reconcile(s,refs,m)
        ensure(all(coverage02.signature(f.stat())==sig for f,sig in refs.values()) and r.raw_file(r.ROOT,PATH)==ptr,'changed')
        return dict(state='historical_receipt',entry=ENTRY,sha256=p['sha256'],batch_id=p['batch_id'],sources=len(refs),
            current=False,rank=False,positions=False,scope=m['allowed_uses'],**status)
    except (OSError,ValueError,TypeError,KeyError,AttributeError,IndexError,csv.Error,zipfile.BadZipFile,ArithmeticError) as exc:
        return dict(state='unavailable',reason=type(exc).__name__)
