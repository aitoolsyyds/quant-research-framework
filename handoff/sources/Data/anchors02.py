"""Point and event links only. Preserve retrospective and incompatible identity evidence separately."""
from windowproof02 import *
from decimal import Decimal
from html import unescape
HIST=DEFS.parent.parent/'历史纳斯达克资格与价格分段_2026-11-30'
FREE=DEFS.parent.parent/'纳斯达克免费数据获取_2026-11-30'
F3=DEFS.parent.parent/'历史资格研究批次与归档边界_2026-11-30'
ROUND3=DEFS.parent.parent/'免费数据缺口攻关_第3轮'
def read_plain(p):
    return ' '.join(unescape(re.sub(r'<[^>]*>',' ',p.read_text(errors='replace'))).split())
def sources(src):
    src.code('anchors02.py')
    obs=src.read(HIST/'derived/security_observations.json','178403cf36627ae8223c88c62020aa3772e1e47a67e82bc4c1f675a702cded74')
    claims=src.read(F3/'derived/issuer_reported_intervals.json','a6e0fed183fffbe757e00bea69e8d2b728ff159bc32828fbfc6e3ff86333b727')
    spans=src.read(HIST/'derived/price_segments.json','cf24afa1e63c93132a0bb8f2c1b3701da91b004c0ba2abd2f2cdeec8345f4ddc')
    market=src.read(ADM/'quality-v2.1-r1/交易所与历史区间双向/d5c893f2e344a6d9/全部窗口.json','b678ca5b310b803df2347ce08f32e72af5d5e1f06a65d517d239bb113f2aaec7')
    require(not market['eligible'] and min(market['refs'])>'2020-12-31','new historical directory')
    require(len(claims)==8 and all(not v['independently_complete_daily_eligibility'] for v in claims),'new claim')
    require(len(spans)==17 and all('CONTINUITY_NOT_APPROVED' in v['membership_status'] for v in spans),'segment state')
    manifest=src.pin(HIST/'requests.jsonl','cfed6caba912774948f2f4421580765bc3136b9467bd2821edaffa9f9ea385eb')
    docs=[json.loads(line) for line in manifest.read_text().splitlines()]
    evidence={}
    def match(f,terms,cik=None):
        row=one(d for d in docs if d['label']==f and d['status']=='downloaded')
        if cik is None:require(row['url']=='https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA2020-164','notice')
        else:require(row['url'].startswith('https://www.sec.gov/Archives/edgar/data/'+str(cik)+'/'),'entity')
        raw=src.pin(HIST/'raw'/f,row['sha256'])
        require(raw.stat().st_size==row['bytes'] and et(row['requested_at_utc']).year>2020,'archive')
        txt=read_plain(raw)
        require(all(t in txt for t in terms),'content '+f)
        evidence[f]=dict(url=row['url'],raw_sha256=row['sha256'],requested_in_archive=row['requested_at_utc'],first_receipt=None)
    old='ACET_old_0001144204-18-051414.html'
    new='ACET_new_0001193125-20-249151.html'
    match(old,['Common Stock','ACET','NASDAQ'],2034)
    match('TORC_2018_10K.html',['Common Stock','TORC','Nasdaq','January 26, 2018'],1720580)
    match(new,['Common Stock','TORC','ACET','Nasdaq','September 15, 2020','September 16, 2020','007002108'],1720580)
    match('Nasdaq_TORC_ACET_20200916.html',['TORC','ACET','007002108','76133L103','September 16, 2020','one-for-seven'])
    for symbol,day,cik,name in [('ACET','2018-09-28',2034,old),('TORC','2020-09-15',1720580,new),('ACET','2020-09-16',1720580,new)]:
        ev=one(q for q in obs if q['date']==day and q['ticker']==symbol)
        require(int(ev['issuer_cik'])==cik and ev['source_id']==name and not ev['continuous_membership_verified'],'bridge')
        evidence[name]['acceptance_reference']=ev['available_at_utc']
    require(et(evidence[new]['acceptance_reference']).date().isoformat()>'2020-09-16','event should not backdate')
    index=src.read(ROUND3/'request_manifest.json','cf1d7fa577d53f65739360d46d2c6e1970235ab270862a95d700b15dbda5fe53')
    notice=one(x for x in index if x['label']=='Apple_split_release.html')
    require(notice['http_status']==200 and notice['url']=='https://www.apple.com/newsroom/2020/07/apple-reports-third-quarter-results/','issuer split')
    orig=src.pin(ROUND3/'evidence'/notice['label'],notice['sha256'])
    text=read_plain(orig)
    require(orig.stat().st_size==notice['bytes'] and all(k in text for k in ['four-for-one','August 31, 2020','August 24, 2020','$0.82','August 13, 2020','August 10, 2020']),'distribution facts')
    evidence[notice['label']]=dict(url=notice['url'],raw_sha256=notice['sha256'],requested_in_archive=notice['attempted_at_utc'],first_receipt=None)
    cover=src.read(FREE/'derived/AAPL_close_action_conditional_batch.json','3ede2b699737050b8554d12c84ad2f96a3607c31ddc2baf43a92ba3daab97ba3')['listing_evidence']
    ref=one(cover['filing'])
    path=src.pin(FREE/'raw/identity/AAPL_0000320193-20-000060.html',cover['source_sha256'])
    require(ref['accessionNumber']=='0000320193-20-000060' and ref['form']=='8-K' and
             all(word in read_plain(path) for word in ['Common Stock','AAPL','Nasdaq']),'8-K')
    evidence[path.name]=dict(accession=ref['accessionNumber'],acceptance_reference=ref['acceptanceDateTime'],raw_sha256=cover['source_sha256'],first_receipt=None)
    counts={}
    for lane,day in DATES.items():
        window=[v for v in claims if v['claimed_start']<=day<=v['data_preparation_end_cap']]
        latest='2020-11-27' if lane=='short' else day
        require(len(window)>0 and all(et(v['public_acceptance_at_utc']).date().isoformat()>latest for v in window),'new earlier filing')
        counts[lane]=dict(observed=day,claims_total=len(claims),covering_observation=len(window),of_these_later_filings=len(window),
            usable_continuous_coverage=0,original_segments=len(spans),verified_segment_count=0,historical_exchange_files_in_newer_control=0)
    return dict(sources=evidence,rejected_fallbacks=counts,
        limitation='Local requests for archived documents are later than the observation. The earliest public and first received clocks remain unknown.')
def pair_check(src,db,dm,stock,action,sessions):
    plan=src.read(DATA/'personal-scope.json',PLAN)
    permit(plan,src.read(DATA/'entitlement-personal.json',RIGHTS))
    pm,pp=get_parent(src,'personal',PKEY)
    ar=one(z for z in src.read(pp.with_name('checks.json'),pm['files']['checks.json'])['records'] if z['symbol']=='AAPL')
    table(db,'ids',MASTER/'master.parquet','security_id as sid,try_cast(cik as bigint) as firm,ticker',
          "where price_role='stocks' and try_cast(cik as bigint) in (2034,1720580,320193)")
    keys=strict(db.execute('select firm,sid,ticker from ids').fetchall(),[2034,1720580,320193])
    require(len(set(group[0] for group in keys.values()))==3 and keys[1720580][1]=='ACET' and keys[320193][1]=='AAPL' and
       sha(keys[320193][0].encode())==ar['id_sha256'],'master identity')
    table(db,'ep',MASTER/'periods.parquet','security_id as sid,valid_from,valid_to,symbol_hint,exchange_hint,eligible,known_from',
          "where security_id in (select sid from ids) and valid_from<='2020-11-27' and valid_to>'2018-01-01'")
    def at(firm,d):
        return db.execute('''select symbol_hint from ep where sid=? and valid_from<=? and valid_to>?''',[keys[firm][0],d,d]).fetchall()
    require(at(1720580,'2020-09-15')==[('TORC',)] and at(1720580,'2020-09-16')==[('ACET',)] and not at(2034,'2020-09-16'),'end-exclusive')
    require(not db.execute("select count(*) from ep where eligible='YES' or coalesce(known_from,'')<>''").fetchone()[0],'new interval signal')
    for lane,day in DATES.items():
        rows=db.execute("""select sid from read_parquet(?) where lane=? and d=? and not outlier and ticker='ACET'""",
            [str(Z/'开发段固定名单.parquet'),lane,day]).fetchall()
        require(rows==[(keys[1720580][0],)],'pool mapping')
    table(db,'act',action,'ticker,contraticker,date,action,try_cast(value as decimal(22,10)) as x',
          "where date between '2020-07-30' and '2020-09-30' and (ticker in ('AAPL','TORC','ACET') or contraticker in ('TORC','ACET'))")
    counts=db.execute("""select
      countif(ticker='ACET' and date='2020-09-16' and action='tickerchangefrom' and contraticker='TORC'),
      countif(ticker='ACET' and date='2020-09-16' and action='tickerchangeto' and contraticker='ACET'),
      countif(ticker='TORC' and date='2020-09-16' and action='tickerchangeto' and contraticker='ACET'),
      countif(ticker='ACET' and date='2020-09-16' and action='split'),
      countif(ticker='AAPL' and date='2020-08-31' and action='split' and x=4),
      countif(ticker='AAPL' and date='2020-08-07' and action='dividend' and x*4=0.82),
      countif(ticker='AAPL' and action='dividend' and x=0.82) from act""").fetchone()
    require(counts==(1,1,0,1,1,1,0),'event identity or unit')
    table(db,'sample',stock,'date,closeunadj,close',
       "where ticker='AAPL' and date between '2020-07-30' and '2020-09-30'")
    prices=db.execute('select * from sample order by date').fetchall()
    require([t[0] for t in prices]==[d for d in sessions if '2020-07-30'<=d<='2020-09-30'],'event dates')
    delta=[abs(Decimal(nominal)-Decimal(split)*(4 if d<'2020-08-31' else 1)) for d,nominal,split in prices]
    exact=delta.count(0)
    small=sum(0<x<=Decimal('0.005') for x in delta)
    require(exact==32 and small==12 and len(delta)==44,'event scale')
    return dict(acet=dict(prior_entity=2034,later_entity=1720580,distinct=True,
          prior_sid=sha(keys[2034][0].encode()),later_sid=sha(keys[1720580][0].encode()),
          previous_symbol='TORC',last_prior='2020-09-15',new_symbol='ACET',first_new='2020-09-16',
          interval='[start,end)',confirmed_both_observations=True,vendor_from_link=True,vendor_to_is_self_reference=True,two_way_action_link=False,independent_bridge_required=True,reverse_split_event_seen=True,
          first_available=None,continuous=False,wrong_entity_rejected=True,old_symbol_rejected_on_boundary=True),
      apple=dict(sid=ar['id_sha256'],issuer_split_effective='2020-08-31',multiplier_from_notice=4,
          issuer_cash_record_date='2020-08-10',issuer_cash_payable_date='2020-08-13',
          dividend_scaled_to_original_matches=True,vendor_ex_date_independently_proved=False,
          nominal_and_split_scale_days=len(delta),exact=exact,nonzero_difference_at_most_half_cent=small,
          rounding_policy_proved=False,price_conflicts_not_cleared=small,actual_cashflow_proved=False,
          dividend_total_return_series_checked=False),
      labels='Point diagnostics, no claims on actual account credit, all distributions, exit rights, total returns or full-day eligibility.')
def compute():
    personal_checks()
    src=Sources()
    proof=sources(src)
    cfg,sessions,dm,dp,files,times,now=get_sources(src)
    src.pin(DEFS,dm['sources']['results/'+str(DEFS.relative_to(ROOT))])
    ref=MARKET/'actions'/SNAP/'manifest.json'
    actions=src.read(ref,dm['sources']['results/'+str(ref.relative_to(ROOT))])
    path=getfile(src,{'actions':actions},'actions',2020)
    db=duckdb.connect(':memory:',config={'threads':1,'max_temp_directory_size':'0B','memory_limit':'512MB','temp_directory':str(DATA/'tmp')})
    try:proof.update(pair_check(src,db,dm,files[2],path,sessions))
    finally:db.close()
    return src,proof
if __name__=='__main__':
    s,p=compute()
    print(len(s.pins),p['rejected_fallbacks'],p['apple']['exact'],p['apple']['price_conflicts_not_cleared'])
