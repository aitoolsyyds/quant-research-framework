"""SEC corroboration for already flagged field observations. A filing point never becomes daily Nasdaq eligibility."""
from issuer_v1.anomaly_days import *
NEEDED={'2019q3':'a7005aaf856174e4310940b378997ea324cc9ea523876d12a951e8aaaf12804c',
        **{k:v for k,v in QUARTERS.items() if k!='2020q2'}}
def evidence(src,cases):
    selected={}
    for r in cases:
        a=r['accession']
        point={k:r[k] for k in ('cik','accession','form','filed','period_end','amended','ticker','received_from')}
        require(selected.setdefault(a,point)==point and r['filed']<r['day'] and r['received_from'].astimezone(NY).date().isoformat()<r['day'],'time linkage')
    require(len(selected)==21,'as-of source count')
    observed={}
    for q,pin in NEEDED.items():
        root=SEC/'财务报表数据集/披露附注'/q
        source=src.read(root/'来源.json',pin)
        path=src.pin(root/'原包.zip',source['sha256'])
        require(source['url'].endswith('/'+q+'_notes.zip') and path.stat().st_size==source['bytes'],'archive identity')
        with zipfile.ZipFile(path) as z:
            require(all(z.namelist().count(n)==1 for n in ('sub.tsv','dim.tsv','txt.tsv')),'archive names')
            records={}
            for sub in tsv(z,'sub.tsv'):
                a=sub['adsh']
                if a not in selected:continue
                identity=selected[a]
                require(a not in records and a not in observed and identity['cik']==sub['cik'].zfill(10) and identity['form']==sub['form'],'issuer mismatch')
                at=datetime.fromisoformat(sub['accepted']).replace(tzinfo=NY)
                delta=(at-identity['received_from']).total_seconds()
                records[a]=dict(notes_quarter=q,notes_url=source['url'],archive_downloaded_at=source['at'],filing_date_matches=identity['filed'].replace('-','')==sub['filed'],
                    notes_period=sub['period'],notes_minus_accepted_seconds=int(delta),period_end_matches=identity['period_end'].replace('-','')==sub['period'])
            wanted={a.encode() for a in records}
            cells=defaultdict(lambda:defaultdict(list))
            dims={}
            with z.open('txt.tsv') as f:
                header=f.readline().decode().strip().split('\t')
                require([header[i] for i in (0,1,2,3,10,11,12,18,19)]==['adsh','tag','version','ddate','dimh','dimn','coreg','context','value'],'schema')
                for row in f:
                    if row[:20] not in wanted:continue
                    item=row.decode('utf8').rstrip('\r\n').split('\t',19)
                    if item[1] not in KEYS:continue
                    require(len(item)==20 and item[2].startswith('dei/'),'DEI version')
                    label=(item[0],item[2],item[3],item[10],item[11],item[12],item[18])
                    cells[label][item[1]].append(item[19])
                    dims[item[10]]=None
            for d in tsv(z,'dim.tsv'):
                if d['dimhash'] in dims:
                    require(dims[d['dimhash']] is None,'duplicate dimension')
                    dims[d['dimhash']]=d['segments']
            for a,doc in records.items():
                hints=[]
                for k,c in cells.items():
                    if k[0]!=a:continue
                    complete=set(c)==KEYS and all(len(v)==1 for v in c.values()) and not k[5] and bool(k[6])
                    title=c['Security12bTitle'][0] if c['Security12bTitle'] else ''
                    same=c['TradingSymbol']==[selected[a]['ticker']]
                    nasdaq=c['SecurityExchangeName']==['NASDAQ']
                    common=bool(re.search(r'\bcommon (?:stock|shares)\b',title,re.I)) and not re.search(r'\b(?:notes?|warrants?|units?|preferred|rights?|depositary|debentures?)\b',title,re.I)
                    dimension='explicit_common' if dims[k[3]]==TARGET and k[4]=='1' else 'unsegmented' if k[4]=='0' else 'other'
                    hints.append(dict(key=sha(encode(k)),facts=sha(encode(dict(c))),complete=complete,symbol_matches=same,market_matches=nasdaq,
                        common_name=common,dimension=dimension,period_matches=k[2]==doc['notes_period']))
                found=[h for h in hints if all(h[k] for k in ('complete','symbol_matches','market_matches','common_name','period_matches')) and h['dimension']!='other']
                if not hints:status='no_cover_labels'
                elif len(found)!=1:status='ambiguous_or_other_cover'
                elif not doc['filing_date_matches'] or abs(doc['notes_minus_accepted_seconds'])>30:status='filing_time_discrepancy'
                elif not doc['period_end_matches']:status='period_discrepancy'
                elif selected[a]['amended']:status='amendment_requires_review'
                else:status='aligned_filing_labels_only'
                observed[a]=dict(doc,contexts=hints,alignment=status)
            print('SEC extract',q,len(records),flush=True)
    for a,identity in selected.items():
        if a not in observed:
            require(identity['form']=='10-K/A' and identity['amended'] and identity['filed']=='2020-09-08','unanticipated gap')
            observed[a]=dict(notes_quarter=None,contexts=[],alignment='amendment_not_in_notes_extract')
        observed[a].update(accession=a,public_filing_index='https://www.sec.gov/Archives/edgar/data/'+str(int(identity['cik']))+'/'+a.replace('-','')+'/'+a+'-index.htm',
             cik_sha256=sha(identity['cik'].encode()),form=identity['form'],amended=identity['amended'],filed=identity['filed'],period_end=identity['period_end'],
             acceptance_ny=identity['received_from'].astimezone(NY).isoformat(),acceptance_utc=identity['received_from'].astimezone(timezone.utc).isoformat(),
             first_public_at=None,first_received_at=None,listing_qualified=False)
    return observed
def snapshot():
    personal_checks()
    src=Sources()
    for name in ('handoff.py','issuer_v1/notes.py','issuer_v1/flag_covers.py','source02.py','archive02.py','edgar02.py'):
        src.code(name)
    with engine() as db:cases,days=flagged(src,db)
    observations=evidence(src,cases)
    by_key=[]
    for r in cases:
        point=observations[r['accession']]
        require(sha(r['cik'].encode())==point['cik_sha256'] and r['symbol_hint']==r['ticker'],'unresolved issuer assignment')
        by_key.append(dict(lane=r['lane'],day=r['day'],flag=r['flag'],id_sha256=r['h'],permanent_vendor_key_sha256=sha(r['permaticker'].encode()),
            symbol_sha256=sha(r['symbol_hint'].encode()),cik_sha256=point['cik_sha256'],securities_for_cik=r['cik_size'],venue_basis=r['venue_evidence'],
            original_volume_hash=r['raw_volume_hash'],other_filings_dated_same_day=r['same_day'],prior_filing=r['accession'],cover=point['alignment'],
            finra_line_sha256=r['finra_line_sha256'],finra_status=r['finra_status'],eligibility=False,independent_tape_volume=None,
            exchange_first_received_at=None,halt_or_no_trade=None,tradeability=None,correction=None,eligible_for_scoring=False))
    obj=dict(schema='02-anomaly-corroboration/1',regulator=days,filings=observations,cells=by_key,sources=src.pins,
        description='Prior filing means latest SEC 10-Q, 10-K or amendment filed and accepted before this session day, from July 2019. Same-day documents are counted separately. Not a signal timing rule.',
        scope='Local personal historical volume diagnostics only. FINRA off-exchange is not a consolidated exchange tape. No inference from absent symbols.')
    return obj
if __name__=='__main__':
    storage()
    record=snapshot()
    verify_sources(record['sources'])
    print('filings',Counter(o['alignment'] for o in record['filings'].values()),'cells',Counter((r['flag'],r['cover']) for r in record['cells']))
    target=BASE/'flag-corroboration.json'
    with locked(BASE,True):
        if not target.exists():put(target,encode(record))
        require(target.read_bytes()==encode(record),'prior sample changed')
        print('checks',digest(target),len(record['sources']))
