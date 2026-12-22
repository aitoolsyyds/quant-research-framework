"""Offline, narrow SEC cover extraction. The archive is not a first-receipt journal."""
from issuer_v1.capture import BASE
from edgar02 import SEC,CLOCK
from handoff import *
from collections import Counter,defaultdict
from zoneinfo import ZoneInfo
import io,zipfile,duckdb
QUARTERS={'2019q4':'f0a6e10839c65755e3961b6eac8a5c84ba3a8e7a1fe46b96d53865d97a054d62',
 '2020q1':'cd9bc090790a5973f0a6892c0a6ec563adf8773d2022f71d8211e19149a06448',
 '2020q2':'a3085cfe15386b46340f270abea22fe81b18b2c49bd9a0d7314a083225f74c80',
 '2020q3':'f015cb172f14ef4b9c84d752755841832e083445217100a6650fc50edf2c37eb',
 '2020q4':'b6c7360d3eae0b748b52aea5b5315a18e6408b457982603bf43f50f2b4109c0c'}
CIK={'0000320193':'AAPL','0000789019':'MSFT'}
NY=ZoneInfo('America/New_York')
TARGET='ClassOfStock=CommonStock;'
KEYS={'Security12bTitle','TradingSymbol','SecurityExchangeName'}
def engine():
    return duckdb.connect(':memory:',config={'threads':1,'max_temp_directory_size':'0B','memory_limit':'420MB',
              'TimeZone':'America/New_York','temp_directory':str(DATA/'tmp')})
def times(src):
    receipt=src.read(CLOCK/'回读.json','c6bcfb1f2c4d528d5f6061627be6c52570a84cb21872d3121a85ca89afec81c7')
    p=src.pin(CLOCK/'时序.parquet',receipt['digest'])
    with engine() as db:
        rs=db.execute("""select cik,accession,form,cast(valid_from as varchar),filed,received_from,amended,subjects,clock_conflict,public_at,vendor_at
         from read_parquet(?) where cik in ('0000320193','0000789019') and form in ('10-K','10-Q','10-Q/A','10-K/A')
         and filed between '2019-10-01' and '2020-11-27' order by filed,accession""",[str(p)]).fetchall()
    t={}
    for cik,ad,form,end,filed,at,amended,n,conflict,pub,vendor in rs:
        require(ad not in t and not amended and n==1 and not conflict and pub is None and vendor is None,'timeline change')
        t[ad]=dict(cik=cik,accession=ad,symbol=CIK[cik],form=form,period_end=end,filed=filed,accepted_ny=at.astimezone(NY).isoformat(),
                   accepted_utc=at.astimezone(timezone.utc).isoformat(),first_public_at=None,first_local_at=None,signal_available_at=None,
                   index='https://www.sec.gov/Archives/edgar/data/'+str(int(cik))+'/'+ad.replace('-','')+'/'+ad+'-index.htm')
    require(len(t)==10 and Counter(x['symbol'] for x in t.values())=={'MSFT':5,'AAPL':5},'selection')
    return t
def tsv(z,file):
    return csv.DictReader(io.TextIOWrapper(z.open(file),encoding='utf-8'),delimiter='\t',quoting=csv.QUOTE_NONE)
def readquarter(src,q,t):
    meta=SEC/'财务报表数据集/披露附注'/q/'来源.json'
    info=src.read(meta,QUARTERS[q])
    require(info['url']=='https://www.sec.gov/files/dera/data/financial-statement-notes-data-sets/'+q+'_notes.zip','SEC notes path')
    p=src.pin(meta.with_name('原包.zip'),info['sha256'])
    require(p.stat().st_size==info['bytes'] and datetime.fromisoformat(info['at']).year>2020,'archive version')
    sub={}
    dimensions={}
    columns=defaultdict(dict)
    with zipfile.ZipFile(p) as z:
        require(all(z.namelist().count(k)==1 for k in ['sub.tsv','txt.tsv','dim.tsv']),'SEC path collision')
        for r in tsv(z,'sub.tsv'):
            ad=r['adsh']
            if ad not in t:continue
            a=t[ad]
            require(ad not in sub and r['cik'].zfill(10)==a['cik'] and r['form']==a['form'],'identity')
            vendor_filed=datetime.strptime(r['filed'],'%Y%m%d').date().isoformat()
            conflict=a['filed']!=vendor_filed
            require(not conflict or (ad,a['filed'],vendor_filed)==('0001564590-20-034944','2020-07-30','2020-07-31'),'new filing date conflict')
            require(conflict==(ad=='0001564590-20-034944'),'review changed filing-date evidence')
            rounded=datetime.fromisoformat(r['accepted']).replace(tzinfo=NY)
            difference=(rounded-datetime.fromisoformat(a['accepted_ny'])).total_seconds()
            require(abs(difference)<=30 and rounded.second==rounded.microsecond==0,'SEC archive minute differs')
            sub[ad]=dict(a,notes_filed=vendor_filed,filing_date_conflict=conflict,sec_archive=q,instance=r['instance'],archive_period=r['period'],archive_accepted_ny=rounded.isoformat(),
                          archive_minus_acceptance_seconds=int(difference),archive_downloaded_at=info['at'],archive_source=info['url'])
        require(len(sub)==2 and {x['symbol'] for x in sub.values()}==set(CIK.values()),'quarter denominator')
        keep={key.encode() for key in sub}
        with z.open('txt.tsv') as f:
            header=f.readline().decode().strip().split('\t')
            require([header[i] for i in (0,1,2,3,10,11,12,18,19)]==['adsh','tag','version','ddate','dimh','dimn','coreg','context','value'],'SEC header')
            for line in f:
                if line[:20] not in keep:continue
                x=line.rstrip(b'\r\n').decode().split('\t',19)
                if x[1] not in KEYS:continue
                require(len(x)==20 and x[2].startswith('dei/') and not x[12] and x[18],'context format')
                cell=columns[x[0],x[2],x[3],x[10],x[11],x[18]]
                require(x[1] not in cell,'duplicate DEI field')
                cell[x[1]]=x[19]
                dimensions[x[10]]=None
        for r in tsv(z,'dim.tsv'):
            if r['dimhash'] in dimensions:
                require(dimensions[r['dimhash']] is None,'duplicate dimension')
                dimensions[r['dimhash']]=r['segments']
    out=[]
    for ad,a in sub.items():
        candidates=[(key,cell) for key,cell in columns.items() if key[0]==ad]
        sameclass=[(k,c) for k,c in candidates if dimensions[k[3]]==TARGET and k[4]=='1']
        require(len(sameclass)==1,'single common stock context '+ad)
        key,c=sameclass[0]
        require(set(c)==KEYS and c['TradingSymbol']==a['symbol'] and c['SecurityExchangeName']=='NASDAQ'
                and c['Security12bTitle'].lower().startswith('common stock,') and key[2]==a['archive_period'],'DEI context '+ad)
        remaining=[(k,v) for k,v in candidates if k!=key]
        require(all(dimensions[k[3]] and 'Notes' in v.get('Security12bTitle','') for k,v in remaining),'inspect other classes '+ad)
        out.append(dict(a,security_title=c['Security12bTitle'],market_dei=c['SecurityExchangeName'],dei_version=key[1],context=key[5],
             dimension=TARGET,dimension_hash=key[3],other_note_contexts=len(remaining),
             same_symbol_notes=sum(1 for k,v in remaining if v.get('TradingSymbol')==a['symbol']),
             security_membership_interval=None,independent_listing_id=None,status='filing_class_observation_only'))
    return out
def collect():
    storage()
    src=Sources()
    for name in ('handoff.py','edgar02.py','issuer_v1/notes.py','issuer_v1/capture.py'):src.code(name)
    t=times(src)
    data=[]
    for quarter in QUARTERS:
        part=readquarter(src,quarter,t)
        print(quarter,[(r['symbol'],r['other_note_contexts'],r['same_symbol_notes'],r['archive_minus_acceptance_seconds']) for r in part],flush=True)
        data.extend(part)
    require(len(data)==len(t) and {r['accession'] for r in data}==set(t),'unmatched accession')
    obj=dict(schema='02-issuer-observations/1',scope='SEC issuer filing, no eligibility or ranking',sources=src.pins,
             rows=sorted(data,key=lambda v:(v['filed'],v['accession'])))
    out=BASE/'observations.json'
    with locked(BASE,True):
        verify_sources(src.pins)
        if not out.exists():put(out,encode(obj))
        require(out.read_bytes()==encode(obj),'prior observation differs')
        print('observations',digest(out))
if __name__=='__main__':collect()
