"""Extract affirmative issuer-reported history, not membership inferred from silence."""
import csv,hashlib,json,math,re,statistics
from datetime import datetime
from pathlib import Path
from bs4 import BeautifulSoup
ROOT=Path(__file__).resolve().parent
OLD=ROOT.parent/'纳斯达克免费数据获取_2026-11-30'

def main():
    plan=json.loads((ROOT/'derived/bounded_filing_plan.json').read_text())
    ledger={r['label']:r for r in map(json.loads,(ROOT/'requests.jsonl').read_text().splitlines())}
    originals={};texts={}
    for f in plan:
        label=f['symbol']+'_'+f['accessionNumber']+'.html';r=ledger[label];assert r['status']=='downloaded'
        p=Path(r['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==r['sha256']
        originals[f['symbol']]=dict(f,source_path=str(p.resolve()),source_url=r['url'],source_sha256=r['sha256'],bytes=r['bytes'])
        texts[f['symbol']]=re.sub(r'\s+',' ',BeautifulSoup(p.read_bytes(),'html.parser').get_text(' ',strip=True)).replace('\xa0',' ')
    # Each expression targets an actual sentence, not a keyword in a cover/index.
    specs=[
      ('META','FB',1326801,'ClassA','2012-05-18',None,'Nasdaq Global Select',r'Our Class A common stock has been listed on the Nasdaq Global Select Market under the symbol "FB" since May 18, 2012\.'),
      ('CERT','CERT',1827090,'common','2020-12-11',None,'Nasdaq',r'Our common stock has been listed on The Nasdaq Stock Market LLC.*?since December 11, 2020\.'),
      ('AVBP','AVBP',1868279,'common','2024-01-26',None,'Nasdaq Global',r'Our common stock has been listed on the Nasdaq Global Market under the symbol “AVBP” since January 26, 2024\.'),
      ('APVO','APVO',1671584,'common','2016-08-01','2019-10-17','Nasdaq Global',r'Our common stock has been listed on The Nasdaq Capital Market.*?from August 1, 2016 to October 17, 2019\.'),
      ('APVO','APVO',1671584,'common','2019-10-18',None,'Nasdaq Capital',r'Our common stock has been listed on The Nasdaq Capital Market.*?from August 1, 2016 to October 17, 2019\.'),
      ('LQDA','LQDA',None,'LiquidiaTechnologies_predecessor_common','2018-07-26','2020-11-18','Nasdaq Capital',r'Between July 26, 2018 and November 18, 2020, the common stock of Liquidia Technologies.*?was listed on the Nasdaq Capital Market under the symbol “LQDA\.”'),
      ('LQDA','LQDA',1819576,'LiquidiaCorp_common','2020-11-19',None,'Nasdaq Capital',r'Our common stock has been listed on the Nasdaq Capital Market under the symbol “LQDA” since November 19, 2020\.'),
      ('EBAY','EBAY',1065088,'common','1998-09-24',None,'Nasdaq Stock Market',r'Our common stock has been traded on The Nasdaq Stock Market SM under the symbol “EBAY” since September 24, 1998\.'),
    ]
    claims=[]
    for request,ticker,cik,klass,start,end,venue,pattern in specs:
        src=originals[request];m=re.search(pattern,texts[request]);assert m,(request,pattern)
        cap=end or src['reportDate']
        claims.append(dict(claim_id=f'{request}:{start}:{cap}',vendor_request_code=request,actual_public_ticker=ticker,
          issuer_cik=cik,class_episode_key=f'ISSUER:{cik}:{klass}' if cik else 'LIQUIDIA_TECHNOLOGIES:common:CIK_UNRESOLVED',
          security_class=klass,venue=venue,claimed_start=start,explicit_claimed_end=end,
          source_statement_extent='explicit closed interval' if end else 'has been listed/traded since start, present-tense at filing',
          data_preparation_end_cap=cap,end_cap_policy='Use explicit end or completed fiscal report period as conservative evidence cap; not an approved research sample period.',
          evidence_type='AFFIRMATIVE_ISSUER_REPORTED_INTERVAL_NOT_INFERRED_BETWEEN_COVERS',
          exact_source_sentence=m.group(),source_character_offset=m.start(),source_path=src['source_path'],source_url=src['source_url'],
          source_sha256=src['source_sha256'],source_accession=src['accessionNumber'],report_date=src['reportDate'],
          public_acceptance_at_utc=src['acceptanceDateTime'],
          use_time_rule='Late historical listing statement may reconstruct membership; never backdate future financial values or treat download time as old public availability.',
          independently_complete_daily_eligibility=False,admissibility='SOURCE_CLAIM_SUPPORTED_RESEARCH_ACCEPTANCE_PENDING',
          unresolved='Venue listing is not daily trading permission;halts/rights/actions and price-class join checked by purpose. No extrapolation after cap.'))
    (ROOT/'derived/issuer_reported_intervals.json').write_text(json.dumps(claims,ensure_ascii=False,indent=2)+'\n')
    observations=[dict(vendor_request_code='AMZN',issuer_cik=1018724,source_path=originals['AMZN']['source_path'],
                      state='CURRENT_MARKET_OBSERVATION_ONLY_NO_SINCE_INTERVAL',
                      exact_source_sentence='Our common stock is traded on the Nasdaq Global Select Market under the symbol “AMZN.”')]
    assert observations[0]['exact_source_sentence'] in texts['AMZN']
    (ROOT/'derived/negative_control_observation.json').write_text(json.dumps(observations,ensure_ascii=False,indent=2)+'\n')
    with (OLD/'derived/price_coverage.csv').open() as f:
        price_sources={(r['symbol'],r['adjustment_mode']):r for r in csv.DictReader(f)}
    price_rows=[];summaries=[]
    for claim in claims:
        modes={}
        for mode in ['raw','split','full']:
            p=OLD/'raw/kibot'/mode/(claim['vendor_request_code']+'.csv');rows={}
            with p.open() as f:
                for r in csv.reader(f):
                    d=datetime.strptime(r[0],'%m/%d/%Y').date().isoformat()
                    if claim['claimed_start']<=d<=claim['data_preparation_end_cap']:rows[d]=list(map(float,r[1:]))
            modes[mode]=rows
            for d,v in sorted(rows.items()):
                price_rows.append(dict(claim_id=claim['claim_id'],vendor_request_code=claim['vendor_request_code'],actual_public_ticker=claim['actual_public_ticker'],
                  class_episode_key=claim['class_episode_key'],date=d,mode=mode,close=v[3],close_numeric_valid=math.isfinite(v[3]) and v[3]>0,
                  price_join_status='WAIT_VENDOR_ALIAS_FB_META' if claim['vendor_request_code']=='META' else ('WAIT_PREDECESSOR_CIK_AND_ACTION_BRIDGE' if claim['issuer_cik'] is None else 'CLASS_AND_AFFIRMATIVE_LISTING_CLAIM_MATCH_PENDING_INDEPENDENT_PRICE'),
                  source_filing_sha256=claim['source_sha256'],price_source_path=str(p.resolve()),
                  price_source_sha256=price_sources[(claim['vendor_request_code'],mode)]['sha256'],
                  daily_trading_permission='NOT_CERTIFIED_BY_LISTING_CLAIM',volume_share_basis='UNVERIFIED'))
        common=set.intersection(*(set(v) for v in modes.values()));num=0
        for d in common:
            raw=modes['raw'][d][3];split=modes['split'][d][3]
            num+=math.isfinite(raw+split) and raw>0 and split>0 and abs(raw-split)<=max(.005,abs(split)*.0001)
        summaries.append(dict(claim_id=claim['claim_id'],request_code=claim['vendor_request_code'],
             mode_rows={m:len(r) for m,r in modes.items()},common_dates=len(common),raw_split_1_to_1_close_dates=num,
             invalid_close_rows=sum(not math.isfinite(v[3]) or v[3]<=0 for r in modes.values() for v in r.values()),
             field_unit_verdict='Self-consistency count only;no inference of absent actions from ratio1.'))
    with (ROOT/'derived/claimed_interval_price_rows.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(price_rows[0]));w.writeheader();w.writerows(price_rows)
    # Explicit issuer dividend assertions; no historical action inferred from absence of text.
    rights=[]
    for symbol in ['CERT','AVBP','LQDA','APVO','META']:
        m=re.search(r'We have never declared or paid[^.]{0,180}\.',texts[symbol],re.I);assert m,symbol
        rights.append(dict(request_code=symbol,assertion_type='ISSUER_REPORTED_NO_CASH_DIVIDENDS_TO_REPORT',
                           exact_source_sentence=m.group(),source_character_offset=m.start(),report_end_cap=originals[symbol]['reportDate'],
                           source_sha256=originals[symbol]['source_sha256'],
                           limitation='Does not assert no stock splits,spin-offs,CVR or all economic rights;not extended beyond filing.'))
    (ROOT/'derived/dividend_assertions.json').write_text(json.dumps(rights,ensure_ascii=False,indent=2)+'\n')
    # Independently published annual extrema are a bounded price-convention anchor,
    # not an assertion of equality on every date or an economic return calculation.
    m=re.search(r'During the year ended December 31, 2025, the closing per share trading price of our common stock fluctuated from a high of \$14\.47 to a low of \$8\.03\.',texts['CERT'])
    assert m,'CERT original annual closing range'
    cr=[r for r in price_rows if r['vendor_request_code']=='CERT' and r['mode']=='raw' and r['date'].startswith('2025')]
    anchor=dict(source_sha256=originals['CERT']['source_sha256'],source_accession=originals['CERT']['accessionNumber'],
                exact_source_sentence=m.group(),source_character_offset=m.start(),
                issuer_reported_high_close_USD=14.47,issuer_reported_low_close_USD=8.03,
                vendor_mode='raw_requested_not_universal_nominality',vendor_rows=len(cr),
                vendor_high_close=max(r['close'] for r in cr),vendor_low_close=min(r['close'] for r in cr),
                interpretation='Extrema differ by one cent each;support comparable USD close scale only,not identical daily close convention or all-date truth.')
    (ROOT/'derived/CERT_annual_close_range_anchor.json').write_text(json.dumps(anchor,ensure_ascii=False,indent=2)+'\n')
    # Action statements actually present in the source. No scan absence => no action.
    actions=[]
    for symbol,needle in [('AVBP','On January 23, 2024, the Company filed an amendment'),('APVO','1-for-44 and 1-for-37')]:
        i=texts[symbol].find(needle);assert i>=0,(symbol,needle)
        actions.append(dict(symbol=symbol,source_sha256=originals[symbol]['source_sha256'],source_character_offset=i,
                            source_excerpt=texts[symbol][max(0,i-70):i+800],
                            status='ORIGINAL_ACTION_STATEMENT_CAPTURED_NOT_COMPLETE_ACTION_PANEL'))
    (ROOT/'derived/action_statement_readback.json').write_text(json.dumps(actions,ensure_ascii=False,indent=2)+'\n')
    (ROOT/'derived/interval_price_summary.json').write_text(json.dumps(summaries,ensure_ascii=False,indent=2)+'\n')
    (ROOT/'derived/source_registry.json').write_text(json.dumps(list(originals.values()),ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(dict(originals=len(originals),affirmative_claims=len(claims),code_count=6,known_claim_issuer_ciks=6,unresolved_predecessor_entities=1,mode_date_rows=len(price_rows),summaries=summaries),indent=2))

if __name__=='__main__':main()
