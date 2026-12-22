"""A strictly separate, public EDGAR original-filing check. The unit of observation is a filing, not a tradable share."""
from leaf02 import *
from datetime import date
from decimal import Decimal
from zoneinfo import ZoneInfo
import xml.etree.ElementTree as ET
import duckdb
from collections import defaultdict
SEC=ROOT/'金融数据中心/01_原始数据源/SEC'
CLOCK=ROOT/'金融数据中心/00_执行管理/quality-v2.1-r1/双时间申报账/62f3fc0e3a23fa28/FISCAL'
HIST=ROOT/'因子研究与量化选股/研究数据/历史纳斯达克资格与价格分段_2026-11-30'
SCOPE='ed2a8c26e695ce1423b5cb2ad78ce8e0ee9c5ca3b0dcad21bad8341092a4f25d'
def only(it,why):
    values=list(it)
    require(len(values)==1,why)
    return values[0]
def tag(n):return n.tag.split('}')[-1]
def text(n):return ' '.join(''.join(n.itertext()).split())
def extract(raw,s):
    require(b'<!DOCTYPE' not in raw and b'<!ENTITY' not in raw,'unsupported declarations')
    root=ET.fromstring(raw)
    ctx={}
    units={}
    facts=defaultdict(list)
    for n in root.iter():
        if tag(n)=='context':
            cid=n.get('id')
            require(cid and cid not in ctx,'context collision')
            def get(t):
                vals=[text(q) for q in n.iter() if tag(q)==t]
                return only(vals,t) if vals else None
            ctx[cid]=dict(cik=get('identifier'),start=get('startDate'),end=get('endDate'),instant=get('instant'),
               dimensions=[text(q) for q in n.iter() if tag(q) in ('typedMember','explicitMember')],
               segmented=any(tag(q) in ('segment','scenario') for q in n.iter()))
        elif tag(n)=='unit':
            uid=n.get('id')
            require(uid and uid not in units,'unit collision')
            units[uid]=text(n)
        elif tag(n) in ('nonNumeric','nonFraction'):
            facts[n.get('name')].append(n)
    def duration(ref):
        t=ctx[ref]
        return t['cik']==s['cik'] and t['start']==s['fiscal_start'] and t['end']==s['end'] and t['instant'] is None
    def field(name):
        n=only(facts['dei:'+name],name)
        require(duration(n.get('contextRef')) and not ctx[n.get('contextRef')]['segmented'],'filing entity context')
        return text(n)
    require(field('EntityCentralIndexKey')==s['cik'] and field('AmendmentFlag')=='false' and field('DocumentType')=='10-K','entity or amendment')
    require(field('DocumentFiscalYearFocus')=='2020' and str(datetime.strptime(field('DocumentPeriodEndDate'),'%B %d, %Y').date())==s['end'],'fiscal period mismatch')
    require(360<=(date.fromisoformat(s['end'])-date.fromisoformat(s['fiscal_start'])).days<=371,'not annual')
    cover=defaultdict(dict)
    for name in ('Security12bTitle','SecurityExchangeName','TradingSymbol'):
        for n in facts['dei:'+name]:
            ref=n.get('contextRef')
            require(name not in cover[ref],'conflicting cover facts')
            cover[ref][name]=text(n)
    c,record=only(((c,part) for c,part in cover.items() if 'common stock' in part.get('Security12bTitle','').lower()
             and ctx[c]['dimensions']==['us-gaap:CommonStockMember'] and duration(c)),'ambiguous security')
    require(record['TradingSymbol']==s['symbol'] and record['SecurityExchangeName'] in ('The Nasdaq Stock Market LLC','Nasdaq'),'class/exchange/ticker')
    # Exchange debt rows can use an identical symbol. Never join by symbol alone.
    other=[part for k,part in cover.items() if k!=c]
    require(all('notes' in v.get('Security12bTitle','').lower() for v in other),'new class to review')
    def value(name,instant=False):
        numbers=set()
        contexts=set()
        matches=0
        for n in facts['us-gaap:'+name]:
            ref=n.get('contextRef')
            cx=ctx[ref]
            if cx['segmented'] or cx['cik']!=s['cik']:continue
            if (cx['instant']==s['end'] and not cx['start'] and not cx['end']) if instant else duration(ref):
                require(units[n.get('unitRef')]=='iso4217:USD' and n.get('scale')=='6' and n.get('decimals')=='-6','currency or scale')
                require(n.get('format')=='ixt:numdotdecimal' and not n.get('sign') and not n.get('continuedAt'),'unsupported numeric format')
                digits=text(n)
                require(re.fullmatch(r'\d{1,3}(?:,\d{3})*|\d+',digits),'unexpected decimal')
                amount=int(digits.replace(',',''))*10**6
                numbers.add(amount)
                contexts.add(ref)
                matches+=1
        return dict(value=only(numbers,'conflicting or missing '+name),context=only(contexts,'multiple contexts '+name),occurrences=matches,
                    tag='us-gaap:'+name,unit='USD',original_scale=6,decimals=-6,period='instant' if instant else 'duration')
    terms={'gp':value('GrossProfit'),'revenue':value('RevenueFromContractWithCustomerExcludingAssessedTax'),
        'cost':value('CostOfGoodsAndServicesSold'),'assets':value('Assets',True),'balance':value('LiabilitiesAndStockholdersEquity',True)}
    require(len({terms[k]['context'] for k in ['gp','revenue','cost']})==1 and terms['assets']['context']==terms['balance']['context'],'entity context')
    amounts={k:x['value'] for k,x in terms.items()}
    require(amounts['revenue']-amounts['cost']==amounts['gp'],'gross profit inconsistency')
    require(amounts['assets']==amounts['balance'] and amounts['assets']>0,'asset inconsistency')
    fraction=Decimal(amounts['gp'])/Decimal(amounts['assets'])
    return dict(issuer=field('EntityRegistrantName'),scope='original_filing_check',cover_context=c,share_class='common stock',market='XNAS',
        identity_key='SEC:'+s['cik']+':'+s['accession']+':'+c,identity_level='filing_class_observation_only',
        other_notes_excluded=len(other),same_label_notes=sum(v.get('TradingSymbol')==s['symbol'] for v in other),
        amounts=terms,arithmetic=dict(expression='GrossProfit / Assets',unit='ratio',precision='rounded to 10 decimal places',
               value=str(fraction.quantize(Decimal('0.0000000001'))),purpose='reported_amount_reconciliation_only'),
        not_amendment=True,asof_class_membership=None,permanent_security_id=None,first_public_at=None,first_received_at=None,
        rule_available_at=None,signal_available_at=None,historical_rank_eligible=False)
def inputs(src):
    plan=src.read(DATA/'sec-scope.json',SCOPE)
    timing=src.read(CLOCK/'回读.json','c6bcfb1f2c4d528d5f6061627be6c52570a84cb21872d3121a85ca89afec81c7')
    timeline=src.pin(CLOCK/'时序.parquet',timing['digest'])
    db=duckdb.connect(':memory:',config={'threads':1,'memory_limit':'256MB','max_temp_directory_size':'0B','TimeZone':'America/New_York','temp_directory':str(DATA/'tmp')})
    try:
        records=[]
        for s in plan['registry']:
            accession=s['accession']
            url='https://www.sec.gov/Archives/edgar/data/'+str(int(s['cik']))+'/'+accession.replace('-','')+'/'
            require(s['source']==url+s['document'] and s['index']==url+accession+'-index.htm','registry link')
            if s['symbol']=='MSFT':
                meta=src.read(HIST/'derived/source_registry.json','5ea81cd99e94a701cf2129a3f767322961c02de0df94fbbddf488802c2606a9f')
                proof=only((a for a in meta if a['source_id']=='MSFT_2020_10K.html'),'registry key')
                path=HIST/'raw/MSFT_2020_10K.html'
                downloaded=proof['downloaded_at_utc']
                require(proof['accession']==accession and int(proof['issuer_cik'])==int(s['cik']),'identifier')
            else:
                require(s['symbol']=='AAPL','scope')
                path=SEC/'原始申报文件'/str(int(s['cik']))/accession.replace('-','')/s['document']
                proof=src.read(path.with_suffix('.htm.json'),'e8e8816ad7921a1b1137dcd904816081dd579691f726ab41224a9ced8355239b')
                downloaded=proof['at']
            require(s['source']==proof['url'] and proof['sha256']==s['sha256'],'file receipt')
            raw=src.pin(path,s['sha256']).read_bytes()
            require(len(raw)==proof['bytes'],'length')
            results=db.execute("""select cik,form,cast(valid_from as varchar),filed,received_from,amended,subjects,
                    public_at,vendor_at,clock_conflict from read_parquet(?) where accession=?""",[str(timeline),accession]).fetchall()
            cik,form,end,filed,at,amended,subjects,public,vendor,conflict=only(results,'timeline distinct')
            require(cik==s['cik'] and form=='10-K' and end==s['end'] and filed==s['filed'] and not amended and subjects==1,'clock identity')
            require(at.isoformat()==s['accepted_ny'] and at.astimezone(ZoneInfo('America/New_York')).isoformat()==s['accepted_ny'],'EDGAR acceptance mismatch')
            require(not conflict and public is None and vendor is None and datetime.fromisoformat(downloaded)>at,'recheck clock evidence')
            record=extract(raw,s)
            records.append(dict(record,**s,form=form,archive_downloaded_at=downloaded))
    finally: db.close()
    require(len(records)==2 and len({r['identity_key'] for r in records})==2,'denominator')
    return plan,records
def build():
    storage()
    src=Sources()
    for k in ['edgar02.py','edgar_view.py']:src.code(k)
    plan,records=inputs(src)
    from edgar_view import render
    page=render(plan,records)
    package=dict(schema='sec-fy2020-crosscheck/1',units='USD',rule='annual_gp_assets_arithmetic_v1',records=records,
      observations='2020 individual filing covers only',not_for_ranking=True,rights=plan['access_and_reuse'],
      missing=['continuous_eligibility','permanent_security_key','first_publication','historical_local_first_receipt','point_in_time_version_chain'])
    return src,{'fields.json':encode(package),'index.html':page},dict(issuers=len(records),statements_checked=len(records),
         share_class_observations=len(records),excluded_debt_rows=sum(r['other_notes_excluded'] for r in records),
         debt_same_ticker=sum(r['same_label_notes'] for r in records),ranking_allowed=False,scope=plan['scope'],source=plan['access_and_reuse'])
if __name__=='__main__':print(release('sec',*build()))
