"""Specific already-verified original-document overlays,not general loss defaults."""
import csv,hashlib,json,re
from pathlib import Path
from bs4 import BeautifulSoup
ROOT=Path(__file__).resolve().parent;DATA=ROOT.parent

def main():
    from build_source_map import table
    with (ROOT/'derived/security_master_native.csv').open() as f:master={r['ticker']:r for r in csv.DictReader(f)}
    bb=DATA/'免费数据缺口攻关_第2轮/evidence/BBBY_terminal_8K.html'
    text=' '.join(BeautifulSoup(bb.read_bytes(),'html.parser').stripped_strings).replace('\xa0',' ')
    assert 'without consideration and have no value' in text and 'Friday, September 29, 2023' in text
    m=master['BBBYQ'];assert m['current_company_cik_candidate']=='0000886158'
    terminal=dict(security_id='SHARADAR:'+m['permaticker'],ticker='BBBYQ',issuer_cik='0000886158',
       economic_event_date='2023-09-29',right_type='COMMON_STOCK_CANCELLATION_NO_CONSIDERATION',cash_right_USD=0,
       source_path=str(bb.resolve()),source_sha256=hashlib.sha256(bb.read_bytes()).hexdigest(),
       source_url='https://www.sec.gov/Archives/edgar/data/886158/000119312523247428/d579010d8k.htm',
       limitation='Zero established by actual effective plan,not bankruptcy/default. Do not move zero to2023-05-02 last Nasdaq quote. Intermediate OTC valuations remain missing. OldKibot join rejected;this native ID independently matches old issuer/class.')
    (ROOT/'derived/BBBYQ_primary_cancellation_right.json').write_text(json.dumps(terminal,ensure_ascii=False,indent=2)+'\n')
    source=DATA/'纳斯达克免费数据获取_2026-11-30/derived/KHC_restatement_verified.json';known=json.loads(source.read_text())
    khc=master['KHC'];assert khc['current_company_cik_candidate']==known['issuer_cik']
    overlay=dict(security_id='SHARADAR:'+khc['permaticker'],ticker='KHC',concept='Assets',unit='USD',reportperiod='2017-12-30',
       original_assets=120232000000,corrected_assets=120092000000,
       original_acceptance_utc='2018-02-16T17:39:26.000Z',nonreliance_at_utc='2019-05-06T10:02:30.000Z',
       corrected_10K_acceptance_utc='2019-06-07T21:07:36.000Z',
       earlier_estimates='May6 original8K contains unaudited revised estimates;June7 reliability hold is conservative policy,not absence of earlier information.',
       source_path=str(source.resolve()),source_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
       original_sources=known['source'],
       use_rule='Keep original pre-notice. Do not keep invalidated2017 denominator after notice by assuming AR exclusion of restatements makes it safe. Correction is an independently sourced version,with after-filing delay applied. Broader affected periods need their own scope review;no globalcompany freeze claimed.')
    (ROOT/'derived/KHC_Assets_original_correction_overlay.json').write_text(json.dumps(overlay,ensure_ascii=False,indent=2)+'\n')
    acet=DATA/'历史纳斯达克资格与价格分段_2026-11-30/raw/ACET_new_0001193125-20-246853.html'
    atext=' '.join(BeautifulSoup(acet.read_bytes(),'html.parser').stripped_strings).replace('\xa0',' ')
    assert 'Contingent Value Rights Agreement' in atext and 'RTB101' in atext
    exceptions=[dict(security_id='SHARADAR:'+master['ACET']['permaticker'],ticker='ACET',event_date='2020-09-15',
        exception='LEGACY_TORC_NONTRANSFERABLE_CVR_RTB101',source_path=str(acet.resolve()),source_sha256=hashlib.sha256(acet.read_bytes()).hexdigest(),
        affected_uses='Wealth paths ormomentum total-return windows crossing rights distribution. Postevent holders/new entries do not automatically own legacy CVR.',
        rule='Do not treat reverse-merger history as pure1for7 split return orimputeCVR0;leave dependent window missing until right valuation policy/source accepted.'),
        *[dict(security_id='SHARADAR:'+master[s]['permaticker'],ticker=s,event_date=d,exception='KNOWN_CVR_NOT_INCLUDED_IN_STANDARD_CASH_STOCK_VALUE',
               source_path=str((DATA/'纳斯达克免费数据获取_2026-11-30/derived/security_conditional_batches.json').resolve()),
               affected_uses='Only labels spanning the actual economic event andrights still held;not every prior quotation orfactor date',
               rule='No nominal cap as realized payoff,no omitted right aszero.') for s,d in [('CELG','2019-11-20'),('ABMD','2022-12-22')]]]
    (ROOT/'derived/rights_dependent_use_exceptions.json').write_text(json.dumps(exceptions,ensure_ascii=False,indent=2)+'\n')
    aliases={r['raw_alias']:r['canonical_ticker'] for r in csv.DictReader((ROOT/'derived/cross_table_verified_price_aliases.csv').open())}
    warnings=[];event_rows=0
    for r in table('events'):
        event_rows+=1
        if '42' not in re.findall(r'\d{2}',r['eventcodes']):continue
        canonical=aliases.get(r['ticker'],r['ticker']);m=master.get(canonical)
        warnings.append(dict(ticker_raw=r['ticker'],ticker_canonical=canonical,permaticker=m['permaticker'] if m else '',
            filing_date=r['date'],eventcodes=r['eventcodes'],notice_type='NON_RELIANCE_PREVIOUS_FINANCIAL_STATEMENTS_EVENT42',
            affected_periods='UNKNOWN_REQUIRES_ORIGINAL_SCOPE',affected_concepts='UNKNOWN_DO_NOT_AUTOMATICALLY_FREEZE_ALL_CONCEPTS_FOREVER',
            use_rule='Flag dependent financial versions forscope review;not a future-revision backfill andnot a price/momentum ban. Apply approved availability policy;known exact-primary overlays override generic uncertainty.'))
    with (ROOT/'derived/financial_nonreliance_notices.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(warnings[0]));w.writeheader();w.writerows(warnings)
    (ROOT/'derived/financial_notice_summary.json').write_text(json.dumps(dict(source_event_rows=event_rows,nonreliance_notices=len(warnings),
         native_stock_ids_matched=sum(bool(r['permaticker']) for r in warnings),scope='Potential dependent financial-version reliability notices;not proof every Assets value changed.'),indent=2)+'\n')
    print('Prepared specific primary cancellation,asset correction and3rights exceptions;no labels computed')

if __name__=='__main__':main()
