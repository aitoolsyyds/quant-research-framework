"""Local subscriber manual reconciliation. Never export records or infer market-wide volume."""
from pathlib import Path
from datetime import date,datetime,timezone
import zipfile,json,os
from collections import Counter,defaultdict
import clocks,coverage02,personal as h,receipt as r,read_guard,share_units as unit,journal,versions
from personal import ensure as check
from pair_review import one
PIN='3a047ea4ae6f5bfef2ce3e9d15c792eb4deb6fab2c80acc1635be80ea0a298de'
BASE='Data/anomaly_v1/'
def digest(s):return r.sha(s.encode())
def read(name,pin):
    raw=r.raw_file(r.ROOT,BASE+name)
    check(r.sha(raw)==pin,'changed')
    return r.parse(raw)

def gate(m):
    check(m['status']=='diagnostic_only' and m['purpose']=='anomaly_v1' and m['quality']=='C'
          and m['signal_available_at'] is m['withdrawn_at'] is None and all(v is False for v in m['permissions'].values()),'status')
    check(set(m['allowed_uses'])=={'historical_volume_exceptions','filing_class_observation'},'scope')
    for role in ['diagnostics','personal']:
        ptr=r.raw_file(r.ROOT,'Data/'+role+'/current.json')
        check(r.sha(ptr)==m['sources']['results/Windows-MVP/Data/'+role+'/current.json']
              and r.parse(ptr)['sha256']==m['summary'][role],'parent')
    auth=r.raw_file(r.ROOT,'Data/entitlement-personal.json')
    check(r.sha(auth)==m['summary']['rights'],'rights')
    d=r.parse(auth)
    expiry=d['confirmation']['expiry_at']
    check(d['confirmation']['active_as_confirmed'] is True and (expiry is None or clocks.local(expiry)>datetime.now(timezone.utc)),'expired')
    check(d['granted_scope']['subscriber_only'] and d['granted_scope']['local_only'] and not d['granted_scope']['historical_signal_permission'],'use')

def verify_catalog(registry,path):
    by_file=defaultdict(list)
    for k,v in registry.items():by_file[v['member']].append(k)
    check(len(registry)==23 and sum(v['form']=='8-K' for v in registry.values())==2,'catalog')
    with zipfile.ZipFile(path) as z:
        for name,keys in by_file.items():
            d=json.loads(z.read(name))
            check(name=='CIK'+str(d['cik']).zfill(10)+'.json','catalog owner')
            f=d['filings']['recent']
            for k in keys:
                i=one(n for n,acc in enumerate(f['accessionNumber']) if acc==k)
                v=registry[k]
                check(v['accession']==k and v['filed']==f['filingDate'][i] and v['form']==f['form'][i] and
                      v['period_end']==f['reportDate'][i] and v['primary_uri'].endswith('/'+f['primaryDocument'][i]),'catalog fields')
                check(clocks.local(v['accepted_utc'])==clocks.local(f['acceptanceDateTime'][i]) and v['historical_received_at'] is None,'catalog clock')

def finra(path,stamp,v):
    data=path.read_bytes()
    check(r.sha(data)==v['sha256'] and v['first_historical_receipt'] is None,'regulator')
    lines=data.decode('ascii').splitlines()
    check(lines[0]=='Date|Symbol|ShortVolume|ShortExemptVolume|TotalVolume|Market' and int(lines[-1])==v['records']==len(lines)-2,'file bounds')
    rows={}
    for raw in lines[1:-1]:
        d,symbol,short,exempt,total,market=raw.split('|')
        check(d==stamp and symbol and symbol not in rows and market and all(t.isdigit() for t in (short,exempt,total)),'wire')
        check(int(short)<=int(total) and int(exempt)<=int(total),'volume range')
        rows[symbol]=(digest(raw),int(total)>0)
    return rows

def original_keys(v):
    expected={}
    for line,scope in v['lines'].items():
        for sid,days in scope['review'].items():
            for d,flags in days:
                if 'zero' in flags or 'below_one_unit' in flags:
                    k=(line,sid,d)
                    check(k not in expected,'duplicate original')
                    expected[k]='zero' if 'zero' in flags else 'below_one'
    check(len(expected)==84 and len({k[1] for k in expected})==12,'original coverage')
    return expected

def reconcile(c,refs):
    import pyarrow.parquet as pq
    def path(end):return one(p for k,(p,_) in refs.items() if k.endswith('/'+end))
    def fetch(end,cols,filters):
        return pq.read_table(path(end),columns=cols.split(),filters=filters,use_threads=False).to_pylist()
    original=original_keys(r.parse(path('volume-check.json').read_bytes()))
    rows=c['cells']
    check(len(rows)==len(original) and {(v['lane'],v['id_sha256'],v['day']):v['flag'] for v in rows}==original,'denominator')
    supplemental=r.parse(path('supplemental-fields.json').read_bytes())
    anchor=r.parse(path('flag-corroboration.json').read_bytes())
    reference={(x['lane'],x['id_sha256'],x['day']):x for x in anchor['cells']}
    check(len(reference)==len(rows) and set(reference)==set(original),'anchor')
    days=sorted({d for _,_,d in original})
    check(len(days)==15 and all('2019-10-31'<=d<='2020-11-25' for d in days),'date')
    dates={d.replace('-','') for d in days}
    check(set(c['regulator'])==dates,'regulator coverage')
    prints={d:finra(path('CNMSshvol'+d+'.txt'),d,info) for d,info in c['regulator'].items()}
    catalog=c['registry']
    verify_catalog(catalog,path('submissions.zip'))
    focus={k[1] for k in original}
    master=[v for v in fetch('master.parquet','security_id permaticker cik issuers classes cik_size',[('price_role','=','stocks')]) if digest(v['security_id']) in focus]
    check(len(master)==len(focus),'owner count')
    frozen={}
    for lane,obs in [('long','2020-10-30'),('short','2020-11-25')]:
        records=fetch('开发段固定名单.parquet','sid ticker',[('lane','=',lane),('d','=',date.fromisoformat(obs))])
        for rec in records:
            key=(lane,digest(rec['sid']))
            if key[1] in focus:
                check(key not in frozen,'frozen duplicate')
                frozen[key]=rec['ticker']
    symbols=sorted(set(frozen.values()))
    periods=fetch('periods.parquet','security_id symbol_hint valid_from valid_to venue_evidence known_from eligible',[('symbol_hint','in',symbols)])
    bars={}
    for yr in ('2019','2020'):
        for v in fetch('frequency=1D/year='+yr+'/data_0.parquet','date ticker volume',[('ticker','in',symbols),('date','in',[d for d in days if d.startswith(yr)])]):
            key=(v['date'],v['ticker'])
            check(key not in bars,'bar duplicate')
            bars[key]=v['volume']
    forms=fetch('时序.parquet','cik accession filed received_from form valid_from',[('cik','in',[v['cik'] for v in master]),('filed','>=','2019-07-01'),('filed','<=','2020-11-25'),('form','in',['10-Q','10-K','10-K/A','10-Q/A'])])
    return validate(rows,original,master,periods,frozen,bars,prints,forms,catalog,supplemental,reference)

def validate(rows,original,master,periods,frozen,bars,prints,forms,catalog,supplemental,reference):
    check(len(rows)==len(original) and {(v['lane'],v['id_sha256'],v['day']):v['flag'] for v in rows}==original,'scope changed')
    extra=supplemental['extra']
    notice=extra['exchange_notice']
    other=extra['supplemental_cover']
    check(notice['market_effective_date']==extra['announcement']['market_open']!=extra['subsequent_statement']['described_implementation'],'retain date conflict')
    for v in rows:
        lane,sid,d=v['lane'],v['id_sha256'],v['day']
        symbol=frozen[lane,sid]
        owner=one(q for q in master if digest(q['security_id'])==sid)
        check(owner['classes']==owner['issuers']==1 and owner['cik_size']==v['securities_for_cik'] and
              digest(owner['permaticker'])==v['permanent_vendor_key_sha256'] and digest(owner['cik'])==v['cik_sha256'],'owner')
        seg=one(q for q in periods if q['symbol_hint']==symbol and q['valid_from']<=d<q['valid_to'])
        check(digest(symbol)==v['symbol_sha256'] and digest(seg['security_id'])==sid and seg['venue_evidence']==v['venue_basis']
              and seg['known_from']=='' and seg['eligible']=='NO','period')
        text=bars[d,symbol]
        amount=unit.shares(text,unit.ADJUSTED)
        check(0<=amount<1 and (amount==0)==(v['flag']=='zero') and h.digest_rows([sid,d,text,unit.ADJUSTED])==v['original_volume_hash'],'volume')
        report=prints[d.replace('-','')].get(symbol)
        check((report is None and v['finra_status']=='no_symbol_row' and v['finra_line_sha256'] is None) or
              (report==(v['finra_line_sha256'],True) and v['finra_status']=='positive_off_exchange'),'report match')
        candidates=[b for b in forms if b['cik']==owner['cik']]
        prior=max((b for b in candidates if b['filed']<d and b['received_from'].astimezone(clocks.NY).date().isoformat()<d),key=lambda b:(b['received_from'],b['accession']))
        k=prior['accession']
        reg=catalog[k]
        check(k==v['prior_filing'] and reg['member']=='CIK'+owner['cik']+'.json' and reg['filed']==prior['filed']
              and reg['form']==prior['form'] and reg['primary_uri']==v['primary_document'] and clocks.local(reg['accepted_utc'])==prior['received_from'],'prior')
        n=sum(b['filed']==d for b in candidates)
        check(n==v['other_filings_dated_same_day'] and (n>0)==v['same_day_public_time_unproven'],'same day')
        if v['corroboration']=='prior_rendered_cover':
            cover=one(x for x in supplemental['covers'] if x['accession']==k)
            match=one(x for x in cover['common_classes'] if x['symbol']==symbol)
            check(cover['uri']==v['primary_document'] and match['series']==v['common_class'],'cover')
            if len(cover['common_classes'])>1:check(owner['cik_size']>1 and v['common_class'] in ('Class A','Class B'),'class')
        elif v['corroboration']=='prior_sec_labels':
            check(v['cover']=='aligned_filing_labels_only' and v['additional_source'] is None,'labels')
        else:
            check(extra['symbol']==symbol and v['cover']=='no_cover_labels','supplemental owner')
            if catalog[other['accession']]['filed']<d:
                check(v['corroboration']=='separate_8k_cover' and v['additional_source']==other['uri'],'8k')
            else:check(v['corroboration']=='exchange_announcement_only' and v['additional_source']==notice['url'] and notice['day']<d,'notice')
        check(all(v[key]==value for key,value in reference[lane,sid,d].items()),'anchor drift')
        check(all(v[key] is None for key in ('actual_unadjusted_volume','independent_tape_volume','correction','signal_available_at','continuous_membership','exchange_first_received_at','halt_or_no_trade','tradeability'))
              and all(v[key] is False for key in ('eligible_for_scoring','eligibility','qualified_for_use')),'scope')
    counts={}
    for lane in ('long','short'):
        group=[v for v in rows if v['lane']==lane]
        counts[lane]=dict(cells=len(group),security_keys=len({v['id_sha256'] for v in group}),
            flags=dict(Counter(v['flag'] for v in group)),cover_basis=dict(Counter(v['corroboration'] for v in group)),
            consolidated_volume_verified=0,qualified=0,positive_off_exchange=sum(v['finra_status']=='positive_off_exchange' for v in group),
            same_day_filing=sum(v['same_day_public_time_unproven'] for v in group),multiple_securities=sum(v['securities_for_cik']>1 for v in group))
    return counts

def audit(cache):
    journal.check()
    with r.shared(),read_guard.capture():
        ptr=read('current.json',PIN)
        m=read(ptr['manifest'],ptr['sha256'])
        gate(m)
        check(m['batch_id']==ptr['batch_id'] and len(m['sources'])==86,'batch')
        c=read(ptr['manifest'].replace('manifest.json','checks.json'),m['files']['checks.json'])
        check(c['limits']==m['summary']['limits'] and all(v is False or v is None for v in c['limits'].values()),'limits')
        refs={k:coverage02.source(k,v,cache) for k,v in m['sources'].items()}
        counts=reconcile(c,refs)
        check(counts==c['counts']==m['summary']['counts'],'counts')
        gate(m)
        check(read('current.json',PIN)==ptr,'pointer')
        read_guard.verify()
        return dict(counts=counts,batch=m['batch_id'],entry=PIN,manifest=ptr['sha256'],payload=m['files']['checks.json'],
                    sources=len(refs),grade='C',signal=None,ranking=False,corrections=0,holdings=False,
                    keys=h.digest_rows(sorted(h.digest_rows(v) for v in c['cells'])))

def manual():
    cache={}
    start=datetime.now(timezone.utc).isoformat()
    a=audit(cache)
    second=datetime.now(timezone.utc).isoformat()
    check(a==audit(cache),'repeat')
    root=Path(__file__).resolve().parent
    code={k:r.sha(r.raw_file(root,k)) for k in ['anomaly_review.py','Check-Anomalies.cmd','pair_review.py','receipt.py','coverage02.py','versions.py','personal.py','share_units.py','clocks.py','read_guard.py','journal.py']}
    key=r.sha(versions.encode([a,code]))
    output=dict(task=key,program=code,checks=[start,second],review=a,completed=datetime.now(timezone.utc).isoformat())
    raw=versions.encode(output)
    dest=root/('01-anomaly-receipt-'+r.sha(raw)[:16]+'.json')
    with r.shared():
        ptr=read('current.json',PIN)
        gate(read(ptr['manifest'],ptr['sha256']))
        for name,(stamp,pin) in cache.items():
            coverage02.require(coverage02.source(name,pin,cache)[1]==stamp)
        check(read('current.json',PIN)==ptr,'drift')
        with dest.open('xb') as f:
            f.write(raw)
            f.flush()
            os.fsync(f.fileno())
        check(r.parse(dest.read_bytes())==output,'readback')
    print(dest.name,r.sha(raw),key)
    for lane,q in a['counts'].items():print(lane,q['security_keys'],'keys',q['cells'],'exceptions',q['flags'].get('zero',0),'zeros')
    print('Historical exceptions only. No correction, market-wide inference or ranking.')

if __name__=='__main__':
    import sys
    if sys.argv[1:]!=['--manual']:raise SystemExit('Local manual checks only.')
    try:manual()
    except Exception:
        raise SystemExit('Unavailable. Check personal authorization, volume, evidence and versions.') from None
