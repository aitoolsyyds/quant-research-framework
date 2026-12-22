"""Issuer v1 point observations. No eligibility, cash receipt, decision or signal."""
import csv,io,json,zipfile
from pathlib import Path
from datetime import date,datetime,timezone
from decimal import Decimal
import coverage02,receipt as r,read_guard,clocks

PIN='57ac13e05aab8358625b1b69250e43d39e1b85dccb62738f0414ee347c295061'
ROOT='Data/issuer_v1/'
def need(cond):
    if not cond:raise ValueError('发行人核验不一致')
def fetch(path,key):
    raw=r.raw_file(r.ROOT,ROOT+path)
    need(r.sha(raw)==key)
    return raw

def manual(cache):
    try:
        with r.shared():
            return dict(read(cache),state='observation')
    except (ArithmeticError,AttributeError,IndexError,KeyError,OSError,TypeError,ValueError,zipfile.BadZipFile,csv.Error):
        return dict(state='unavailable')

def read(cache):
    cur=r.parse(fetch('current.json',PIN))
    batch=cur['batch_id']
    path='releases/'+batch+'/'
    need(cur['manifest']==path+'manifest.json' and cur['status']=='diagnostic_only')
    m=r.parse(fetch(cur['manifest'],cur['sha256']))
    need(m['batch_id']==batch and m['status']=='diagnostic_only' and m['quality']=='C' and m['real_data'] is True)
    need(m['signal_available_at'] is m['withdrawn_at'] is None and m['purpose']=='issuer_v1')
    need(set(m['allowed_uses'])=={'filing_class_observation','issuer_action_dates','filing_timestamp_reconciliation'})
    need(all(v is False for v in m['permissions'].values()))
    need(set(m['files'])=={'actions.json','filings.json','index.html'})
    docs={name:fetch(path+name,pin) for name,pin in m['files'].items()}
    refs={k:coverage02.source(k,v,cache) for k,v in m['sources'].items()}
    need(len(refs)==51)
    data=[r.parse(docs[name]) for name in ['filings.json','actions.json']]
    need(all(all(v is None or v is False for v in doc['limits'].values()) for doc in data))
    f,a=[doc['records'] for doc in data]
    summary=compare(f,a,m,refs)
    need(all(coverage02.signature(p.stat())==sig for p,sig in refs.values()))
    fetch('current.json',PIN)
    read_guard.verify()
    return dict(summary,batch=batch,pointer=PIN,manifest=cur['sha256'],sources=len(refs),published=m['published_at'],
                grade='C',ranking=False,eligibility=False,signal=False,execution=False,positions=False)

def compare(f,a,m,refs):
    for name in ['observations.json','index-facts.json']:
        rows=r.parse(r.raw_file(r.ROOT,ROOT+name))['rows']
        lookup={b['accession']:b for b in rows}
        need(len(lookup)==len(rows)==len(f))
        for b in f:
            original=lookup[b['accession']]
            need(all(b[k]==original[k] for k in b.keys()&original.keys()))
            if name=='index-facts.json':
                need(clocks.local(b['accepted_ny']).strftime('%Y-%m-%d %H:%M:%S')==original['accepted_ny_wall'])
    need(len(f)==10 and len(a)==11 and len({b['accession'] for b in f})==10)
    quarters={p.parent.name:p for p,sig in refs.values() if p.name=='原包.zip'}
    need(len(quarters)==5 and set(quarters)=={b['sec_archive'] for b in f})
    filed=[]; offsets=[]; periods=0; originals=0
    for q,p in quarters.items():
        wanted={b['accession']:b for b in f if b['sec_archive']==q}
        found=set()
        with zipfile.ZipFile(p) as z:
            need(z.namelist().count('sub.tsv')==1)
            with io.TextIOWrapper(z.open('sub.tsv'),encoding='utf-8-sig') as stream:
                for row in csv.DictReader(stream,delimiter='\t',quoting=csv.QUOTE_NONE):
                    k=row['adsh']
                    if k not in wanted:continue
                    need(k not in found)
                    found.add(k)
                    b=wanted[k]
                    need(int(row['cik'])==int(b['cik']) and row['form']==b['form'] and row['instance']==b['instance'])
                    need(row['period']==b['archive_period'] and row['filed']==b['notes_filed'].replace('-',''))
                    archive=datetime.fromisoformat(row['accepted']).replace(tzinfo=clocks.NY)
                    accepted=clocks.local(b['accepted_ny'])
                    need(archive==clocks.local(b['archive_accepted_ny']) and accepted==clocks.local(b['accepted_utc']))
                    delta=(archive-accepted).total_seconds()
                    need(delta==b['archive_minus_acceptance_seconds'])
                    offsets.append(delta)
                    different=b['filed']!=b['notes_filed']
                    need(different is b['filing_date_conflict'])
                    if different:filed.append([b['filed'],b['notes_filed']])
                    differs=row['period']!=b['period_end'].replace('-','')
                    need(differs is b['archive_period_differs'])
                    periods+=differs
                    cover=b['original_check']
                    need(cover['title']==b['security_title'] and cover['symbol']==b['symbol'] and b['market']=='XNAS')
                    if cover['scope']=='local_inline_xbrl':
                        need(cover['sha256'] in m['sources'].values())
                        originals+=1
                    else:need(cover['scope']=='web_rendered_cover_observation_only')
                    need(b['eligible'] is False and all(b[key] is None for key in ('independent_listing_id','tradeable','security_membership_interval','first_public_at','first_local_at','signal_available_at')))
        need(found==set(wanted))
    late=ex=cash=split=0
    cutoff=date.fromisoformat(m['summary']['cutoff_for_research'])
    need(cutoff==date(2020,11,27))
    splits=[b for b in a if b['kind']=='split']
    need(len(splits)==1 and splits[0]['new_per_old']==4)
    event=splits[0]
    for b in a:
        need(b['issuer_document_sha256'] in m['sources'].values())
        need(all(b[k] is None for k in ('execution_confirmed','first_historical_receipt','first_public_at','signal_available_at')))
        need(date.fromisoformat(b['declared'])<=date.fromisoformat(b['record']))
        if b['kind']=='cash':
            cash+=1
            need(Decimal(b['nominal_usd_per_share'])==Decimal(b['normalized_usd_per_share'])*b['split_divisor'])
            same=b['symbol']==event['symbol']
            need(b['split_divisor']==(4 if same and b['record']<event['effected'] else 1))
            if same:need(b['issuer_ex_date'] is None)
            else:need(b['declared']<=b['issuer_ex_date']<=b['record']<b['payable'])
            due=date.fromisoformat(b['payable'])
            need(date.fromisoformat(b['record'])<=due)
            late+=due>cutoff
            ex+=b['issuer_ex_date'] is not None
        else:
            split+=1
            need(b['kind']=='split' and b['record']<=b['effected']<=b['first_adjusted_trade'])
    counts=dict(cash=cash,split=split,issuer_ex_dates=ex,filing_date_differences=len(filed),period_end_differences=periods,
                original_documents_local=originals,rendered_covers_only=len(f)-originals,sec_index_checks=len(f))
    need(all(m['summary'][k]==v for k,v in counts.items()))
    return dict(counts,quarters=len(quarters),schedule_only=late,date_conflicts=filed,
                earlier=sum(t<0 for t in offsets),later=sum(t>0 for t in offsets),timing_qualified=0)

if __name__=='__main__':
    import journal
    journal.check()
    with r.shared(),read_guard.capture():
        result=read({})
        result['program']=r.sha(Path(__file__).read_bytes())
        raw=json.dumps(result,sort_keys=True,indent=2).encode()
        dest=Path('01-issuer-review-'+r.sha(raw)[:16]+'.json')
        if not dest.exists():
            with dest.open('xb') as stream:stream.write(raw)
        need(dest.read_bytes()==raw)
        print(dest,r.sha(raw),result['date_conflicts'],result['earlier'],result['later'])
