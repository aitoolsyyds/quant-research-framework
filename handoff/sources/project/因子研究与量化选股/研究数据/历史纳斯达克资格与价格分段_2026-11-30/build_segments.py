"""Offline, case-bounded identity/price evidence; never writes the accepted source tree.

No feature scores, factor tests or portfolio returns are calculated. A price segment
is a routing restriction, not a verified continuous exchange-membership interval.
"""
import csv, gzip, hashlib, json, math, statistics, zipfile
from collections import Counter
from datetime import datetime
from pathlib import Path
from bs4 import BeautifulSoup

ROOT=Path(__file__).resolve().parent
OLD=ROOT.parent/'纳斯达克免费数据获取_2026-11-30'
MULTI=ROOT.parent/'多源组合核查_2026-11-30'
DER=ROOT/'derived'
sources={}

def sha(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()

def register(key,path,url='',available='',scope='original_body',status='readable'):
    p=Path(path)
    sources[key]=dict(source_id=key,path=str(p.resolve()),url=url,bytes=p.stat().st_size,
                      sha256=sha(p),available_at_utc=available,scope=scope,status=status)
    return key

def writejson(name,obj):
    (DER/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')

def writecsv(name,rows):
    if not rows:return
    with (DER/name).open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)

def text(key):
    p=Path(sources[key]['path'])
    return ' '.join(BeautifulSoup(p.read_bytes(),'html.parser').stripped_strings).replace('\xa0',' ')

def load_prices(symbol,mode):
    p=OLD/'raw/kibot'/mode/(symbol+'.csv')
    register(f'PRICE:{symbol}:{mode}',p,scope='accepted_vendor_snapshot_no_header')
    out={}
    with p.open() as f:
        for row in csv.reader(f):
            d=datetime.strptime(row[0],'%m/%d/%Y').date().isoformat()
            if d in out:raise ValueError('duplicate date '+symbol+' '+mode)
            out[d]=list(map(float,row[1:]))
    return out

def main():
    DER.mkdir(exist_ok=True)
    ledger=[json.loads(x) for x in (ROOT/'requests.jsonl').read_text().splitlines()]
    for r in ledger:
        if r['status']=='downloaded':
            register(r['label'],r['path'],r['url'])
            sources[r['label']]['downloaded_at_utc']=r['requested_at_utc']
            assert sources[r['label']]['sha256']==r['sha256']
    # Bind exact SEC acceptance metadata to the original bodies already acquired.
    accession_sources={
      '0001193125-20-249151':'ACET_new_0001193125-20-249151.html',
      '0001193125-20-246853':'ACET_new_0001193125-20-246853.html',
      '0001144204-19-009452':'ACET_old_0001144204-19-009452.html',
      '0001144204-18-051414':'ACET_old_0001144204-18-051414.html',
      '0001823529-22-000038':'Enact_2021_10K.html',
      '0001564590-20-034944':'MSFT_2020_10K.html',
      '0001193125-25-332343':'ACET_2025_reverse_8K.html',
      '0001564590-19-008262':'TORC_2018_10K.html',
      '0001193125-15-336577':'GOOGLE_reorg',
    }
    register('GOOGLE_reorg',MULTI/'evidence/Alphabet_2015_reorg8K.html',
             'https://www.sec.gov/Archives/edgar/data/1652044/000119312515336577/d82837d8k12b.htm')
    register('AAPL_cover',OLD/'raw/identity/AAPL_0000320193-20-000060.html',
             'https://www.sec.gov/Archives/edgar/data/320193/000032019320000060/aapl-20200730.htm',
             '2020-07-30T22:55:04.000Z')
    register('AAPL_split',ROOT.parent/'免费数据缺口攻关_第3轮/evidence/Apple_split_release.html',
             'https://www.apple.com/newsroom/2020/07/apple-reports-third-quarter-results/')
    register('AAPL_prior_verified_batch',OLD/'derived/AAPL_close_action_conditional_batch.json',scope='accepted_case_derivative')
    terminal=json.loads((OLD/'derived/security_conditional_batches.json').read_text())[0]
    assert terminal['case_id']=='completed_merger_ATVI'
    h=terminal['historical_listing_evidence']
    register('ATVI_completion',h['source_path'],h['source_url'],h['available_at_utc'])
    for key,name in [('accepted_price_coverage','price_coverage.csv'),('accepted_current_master','current_master_candidates.csv'),('accepted_cross_mode','cross_mode_quality.json')]:
        register(key,OLD/'derived'/name,scope='accepted_full_4315_snapshot')
    register('frozen_source_manifest',OLD/'snapshots/final_20261130T115334Z/manifest.json',scope='accepted_fixed_manifest_not_a_new_full_source_rescan')
    register('base_field_mapping',OLD/'derived/field_mapping.json',scope='accepted_v3_read_only_mapping')
    register('independent_original_manifest',ROOT.parents[1]/'核查/OSAP_High52_2026-11-30/manifest.json',scope='independent_original_acquisition_receipts')
    # No bulk extraction. Read only the named issuers' filing metadata.
    with zipfile.ZipFile(OLD/'raw/submissions.zip') as z:
        for cik in [1720580,2034,1823529,789019,1652044]:
            j=json.loads(z.read(f'CIK{cik:010d}.json'))
            sets=[j['filings']['recent']]+[json.loads(z.read(x['name'])) for x in j['filings'].get('files',[])]
            for f in sets:
                for i,a in enumerate(f['accessionNumber']):
                    if a in accession_sources:
                        k=accession_sources[a]
                        sources[k].update(accession=a,issuer_cik=str(cik),filing_date=f['filingDate'][i],
                                          available_at_utc=f['acceptanceDateTime'][i],
                                          availability_scope='SEC acceptance anchor, not proof of earliest other public release')
    # Observations and explicit event boundaries. No silently forward-filled eligibility.
    obs=[]
    def observation(key,symbol,cik,klass,date,source,claim,kind='OBSERVATION',end='',note=''):
        assert source in sources
        obs.append(dict(class_episode_key=key,ticker=symbol,issuer_cik=str(cik),class_description=klass,
                        date=date,end_date=end,evidence_kind=kind,claim=claim,source_id=source,
                        available_at_utc=sources[source]['available_at_utc'],
                        continuous_membership_verified=False,limitation=note))
    observation('ACETO:2034:common','ACET',2034,'Common stock',sources['ACET_old_0001144204-18-051414.html']['filing_date'],'ACET_old_0001144204-18-051414.html',
                'Annual report identifies ACET common stock on Nasdaq Global Select; FY2018 quarterly quotes relate to Aceto, not Adicet.')
    observation('ACETO:2034:common','ACET',2034,'Common stock','2019-02-21','ACET_old_0001144204-19-009452.html',
                'Nasdaq notice planned trading suspension at opening 2019-03-04.','PLANNED_EVENT',
                note='Do not equate this notice with actual suspension or delisting effective date.')
    with (OLD/'derived/historical_removal_observations.csv').open() as f:
        aceto=next(x for x in csv.DictReader(f) if x['issuer_cik'].lstrip('0')=='2034')
    register('ACETO_Form25',aceto['source_path'],
             'https://www.sec.gov/Archives/edgar/data/1354457/000135445719000296/primary_doc.xml',aceto['acceptance_at_utc'])
    observation('ACETO:2034:common','ACET',2034,'Common Stock','2019-06-03','ACETO_Form25',
                'Nasdaq removal notification for Aceto common stock.','REMOVAL_NOTIFICATION',
                note='Neither signature date nor filing date is asserted as actual delisting effective date.')
    observation('TORC:1720580:76133L103','TORC',1720580,'Common stock','2018-01-26','TORC_2018_10K.html',
                'Own annual report explicitly says shares began trading Nasdaq Global Select on 2018-01-26.','RETROSPECTIVE_START_EVENT')
    observation('TORC:1720580:76133L103','TORC',1720580,'Common stock','2020-09-15','ACET_new_0001193125-20-249151.html',
                'TORC traded through close 2020-09-15; successor ACET commenced 2020-09-16.','CONFIRMED_TICKER_END_EVENT')
    observation('ADICET:1720580:007002108','ACET',1720580,'Common stock','2020-09-16','ACET_new_0001193125-20-249151.html',
                'Actual commencement ACET on Nasdaq Global Market, new CUSIP007002108.','CONFIRMED_TICKER_START_EVENT')
    observation('ADICET:1720580:007002207','ACET',1720580,'Common stock','2025-12-30','ACET_2025_reverse_8K.html',
                '1-for-16 split, new CUSIP007002207; document filed before planned split-basis trading.','ANNOUNCED_ACTION_BOUNDARY',
                note='Body mixes prospective trading language and effective charter wording; not an after-event trade confirmation.')
    observation('ACTAVIS:1578845:ordinary','ACT',1578845,'Ordinary shares','2015-06-15','Actavis_rename_20150615.html',
                'Issuer release says AGN begins today on NYSE after Actavis rename.','ANNOUNCED_SYMBOL_END_BOUNDARY',
                note='Does not identify every 1993-2015 vendor ACT observation or prove entire prefix is this legal issuer.')
    observation('ADVISORSHARES:1408970:ViceETF','ACT',1408970,'Exchange traded fund','2020-10-13','VICE_transfer_notice.html',
                'Issuer plans ACT Nasdaq to VICE NYSE Arca on/about2020-11-01.','PLANNED_EVENT',
                note='ETF is outside common-equity target; planned transfer date is not confirmed first trade.')
    observation('ADVISORSHARES:1408970:ViceETF','VICE',1408970,'Exchange traded fund','2020-11-01','VICE_2020_497K.html',
                'Dated summary prospectus identifies VICE/NYSE Arca.','DATED_PROSPECTUS_OBSERVATION',
                note='Current provider PDF search snippet says2020-11-02; download404, snippet not treated as acquired original.')
    observation('ENACT:1823529:common','ACT',1823529,'Common stock $0.01','2021-09-16','Enact_2021_10K.html',
                'Own10K explicitly identifies 2021-09-16 as commencement of Nasdaq trading.','RETROSPECTIVE_START_EVENT')
    observation('ENACT:1823529:common','ACT',1823529,'Common stock $0.01','2022-02-28','Enact_2021_10K.html',
                'Cover and market section identify ACT common stock/Nasdaq.','REGISTRATION_AND_MARKET_OBSERVATION')
    for symbol,klass,cusip in [('GOOG','Class C capital stock','02079K107'),('GOOGL','Class A common stock','02079K305')]:
        observation(f'ALPHABET:1652044:{cusip}',symbol,1652044,klass,'2015-10-02','GOOGLE_reorg',
                    'Each predecessor class converted1:1 into corresponding Alphabet class; uninterrupted Nasdaq Global Select trading with distinct CUSIP.','CONFIRMED_REORGANIZATION',
                    note='Same issuer CIK is not a join key between classes; no inference of pre2014 GOOG class identity.')
    observation('APPLE:320193:common2020','AAPL',320193,'Common stock $0.00001','2020-07-30','AAPL_cover',
                'Section12b row binds AAPL common class/Nasdaq. Notes on same cover are separate securities.')
    observation('APPLE:320193:common2020','AAPL',320193,'Common stock $0.00001','2020-08-31','AAPL_split',
                'Issuer announced4-for-1; split-basis trading2020-08-31.','ANNOUNCED_ACTION_BOUNDARY',note='Prior accepted scale anchors reused; no new all-history pass.')
    observation('MICROSOFT:789019:common2020','MSFT',789019,'Common stock $0.00000625','2020-07-30','MSFT_2020_10K.html',
                'Section12b common/MSFT/Nasdaq row. Same cover separately lists notes using MSFT symbol.')
    observation('MICROSOFT:789019:common2003','MSFT',789019,'Common stock','2003-02-18','Microsoft_2003_split_release.html',
                '2003-01-16 issuer release announces2-for-1 with split trading2003-02-18.','ANNOUNCED_ACTION_BOUNDARY')
    observation('MICROSOFT:789019:common2020','MSFT',789019,'Common stock','2026-11-30','Microsoft_splits_faq.html',
                'Current issuer FAQ retrospectively identifies most recent split2003-02-18.','CURRENT_RETROSPECTIVE_REFERENCE',
                note='Not an as-of2019 publication; does not establish complete listing continuity.')
    observation('ACTIVISION:718877:common2023','ATVI',718877,'Common stock','2023-10-13','ATVI_completion',
                'Completed cash merger; eligible common shares convert toUSD95 cash right, exclusions/appraisal/withholding per document.','CONFIRMED_MERGER_TERMINAL_EVENT',
                note='Economic right differs from cash settlement timestamp; no requirement to verify cash receipt for price-only momentum.')
    writejson('security_observations.json',obs)
    # Capture searchable body evidence for independent readback, not an inferred interval table.
    needles={'TORC_2018_10K.html':['Our shares began trading'], 'Enact_2021_10K.html':['the date our common shares commenced'],
             'ACET_new_0001193125-20-249151.html':['previously trading through'],
             'ACET_new_0001193125-20-246853.html':['Contingent Value Rights Agreement','at a ratio of 1-for-7'],
             'MSFT_2020_10K.html':['Common stock, $'], 'GOOGLE_reorg':['Following the consummation'],
             'VICE_transfer_notice.html':['October 13, 2020'], 'Actavis_rename_20150615.html':['begin trading today']}
    snippets=[]
    for key,terms in needles.items():
        t=text(key)
        for term in terms:
            i=t.lower().find(term.lower());assert i>=0,(key,term)
            snippets.append(dict(source_id=key,search_term=term,character_offset=i,excerpt=t[max(0,i-80):i+650]))
    writejson('original_body_readback.json',snippets)
    prices={s:{m:load_prices(s,m) for m in ['raw','split','full']} for s in ['ACET','ACT','AAPL','MSFT','GOOG','GOOGL','ATVI']}
    segments=[]
    def segment(symbol,start,end,key,status,source_ids,limitation,factor=None):
        rows={m:{d:v for d,v in series.items() if start<=d<=end} for m,series in prices[symbol].items()}
        entry=dict(segment_id=f'{symbol}:{start}:{end}',ticker=symbol,start_date=start,end_date=end,
                   class_episode_key=key,identity_status=status,source_ids=source_ids,
                   membership_status='EVENTS_AND_OBSERVATIONS_ONLY_CONTINUITY_NOT_APPROVED',
                   price_modes={m:dict(rows=len(r),first_date=min(r) if r else None,last_date=max(r) if r else None,
                                      source_sha256=sources[f'PRICE:{symbol}:{m}']['sha256']) for m,r in rows.items()},
                   limitation=limitation,currency='USD',nominal_price_and_volume_units='NOT_UNIVERSALLY_VERIFIED',
                   close_feature_status='CONDITIONAL_ENGINEERING_INPUT_NOT_FORMAL_FACTOR_TEST',
                   high_low_status='DATE_FIELD_QA_PLUS_INDEPENDENT_PRICE_CHECK_REQUIRED',
                   price_volume_status='WAIT_VENDOR_VOLUME_SCOPE_AND_SHARE_BASIS',
                   total_return_status='WAIT_DIVIDENDS_ACTIONS_AND_ECONOMIC_RIGHTS_AS_APPLICABLE',
                   split_close_expected_multiple_of_vendor_raw=factor)
        if status.startswith('QUARANTINE') or status.startswith('OUTSIDE'):
            entry['close_feature_status']='EXCLUDE_FROM_NAMED_COMMON_CLASS'
        if factor is not None:
            joined=sorted(set(rows['raw'])&set(rows['split']));res=[]
            for d in joined:
                a=rows['split'][d][3];b=rows['raw'][d][3]*factor
                tolerance=max(.005,abs(a)*.0001)
                res.append(dict(segment_id=entry['segment_id'],date=d,vendor_raw_close=rows['raw'][d][3],split_close=a,
                                expected_factor=factor,expected_split_close=b,absolute_residual=abs(a-b),
                                tolerance=tolerance,scale_check_pass=math.isfinite(a+b) and a>0 and b>0 and abs(a-b)<=tolerance))
            scale.extend(res)
            entry['scale_check']=dict(common_rows=len(res),passed=sum(x['scale_check_pass'] for x in res),
                                      failed=sum(not x['scale_check_pass'] for x in res),
                                      interpretation='Engineering residual screen; tolerance is explicit, not an approved factor-study threshold; not independent price truth.')
        segments.append(entry)
    scale=[]
    segment('ACT','1993-02-17','2015-06-12','ACT:legacy_unresolved','QUARANTINE_LEGACY_NOT_ENACT',
            ['Actavis_rename_20150615.html'],'Entire vendor prefix not proven; NYSE Actavis rename corroborates a reused symbol, not Nasdaq Enact ancestry.')
    segment('ACT','2017-12-13','2020-10-30','ADVISORSHARES:1408970:ViceETF','OUTSIDE_COMMON_EQUITY_TARGET',
            ['VICE_transfer_notice.html','VICE_2020_497K.html'],'ETF hypothesis supported near transfer; full2017 start not confirmed by acquired original. Exclude from Enact history.')
    segment('ACT','2021-09-16','2026-11-27','ENACT:1823529:common','START_EVENT_SUPPORTED_CONTINUITY_CONDITIONAL',
            ['Enact_2021_10K.html'],'Start date confirmed; later listing continuity and dividend-adjusted full mode require their own evidence.',1)
    segment('ACET','1990-03-26','2018-01-25','ACETO:2034:common','QUARANTINE_NOT_ADICET_TORC',
            ['ACET_old_0001144204-18-051414.html','TORC_2018_10K.html'],'Before resTORbio first trading; do not link raw old symbol to Adicet.')
    segment('ACET','2018-01-26','2019-04-02','ACET:ambiguous_vendor_splice','QUARANTINE_AMBIGUOUS_IDENTITY_AND_SCALE',
            ['TORC_2018_10K.html','ACET_old_0001144204-18-051414.html'],'Concurrent unrelated issuers; raw and adjusted histories cannot be reconciled by verified7x16 action factors.',112)
    segment('ACET','2019-04-03','2020-09-15','TORC:1720580:76133L103','CONDITIONAL_VENDOR_PREDECESSOR_MAPPING',
            ['TORC_2018_10K.html','ACET_new_0001193125-20-249151.html','Nasdaq_TORC_ACET_20200916.html'],
            'April3 is an empirical vendor scale break, NOT an official identity/listing event. Keep vendor ACET versus public TORC explicit; residual days isolated.',112)
    segment('ACET','2020-09-16','2025-12-29','ADICET:1720580:007002108','START_EVENT_SUPPORTED_CONTINUITY_CONDITIONAL',
            ['ACET_new_0001193125-20-249151.html','ACET_2025_reverse_8K.html','Nasdaq_ACET_reverse_20251230.html'],
            '2020 actual symbol start verified. Later1for16 is announced boundary corroborated by observed scale; residual dates not auto repaired.',16)
    segment('ACET','2025-12-30','2026-11-27','ADICET:1720580:007002207','ANNOUNCED_NEW_CUSIP_OBSERVED_SCALE_CONDITIONAL',
            ['ACET_2025_reverse_8K.html','Nasdaq_ACET_reverse_20251230.html'],'After-event legal/trade confirmation not downloaded; later current directory is an observation, not full interval.',1)
    for sym in ['GOOG','GOOGL']:
        klass='ClassC' if sym=='GOOG' else 'ClassA'
        bridge='CLASS_BRIDGE:GOOGLE1288776_TO_ALPHABET1652044:'+klass
        segment(sym,'2015-10-01','2015-10-01','GOOGLE:1288776:'+klass,'PRE_EVENT_CLASS_EPISODE_SUPPORTED',
                ['GOOGLE_reorg'],'Before reportedOct2 reorganization; corresponding predecessor class only. No extension to earlier GOOG history.')
        segments[-1]['lineage_bridge_key']=bridge
        segment(sym,'2015-10-02','2015-10-02',None,'WAIT_BOUNDARY_ISSUER_EPISODE',
                ['GOOGLE_reorg'],'Completion occurredOct2 but intraday effective time/session not extracted. Acceptance time is not merger effective time; daily bar issuer episode remains unknown.')
        segments[-1]['lineage_bridge_key']=bridge
        segments[-1]['close_feature_status']='WAIT_BOUNDARY_ISSUER_EPISODE'
        key='ALPHABET:1652044:'+('02079K107' if sym=='GOOG' else '02079K305')
        segment(sym,'2015-10-05','2015-10-06',key,'POST_REPORTED_COMPLETION_CLASS_EPISODE_SUPPORTED',
                ['GOOGLE_reorg'],'Following session afterOct2 report explicitly describing consummated merger; class-specific corresponding1:1 bridge. No exact intraday switch asserted.')
        segments[-1]['lineage_bridge_key']=bridge
    for sym in ['AAPL','MSFT']:
        segment(sym,'2019-01-02','2020-12-31','APPLE:320193:common2020' if sym=='AAPL' else 'MICROSOFT:789019:common2020',
                'CLASS_OBSERVATION_AND_INDEPENDENT_CLOSE_WINDOW',
                ['AAPL_cover','AAPL_prior_verified_batch'] if sym=='AAPL' else ['MSFT_2020_10K.html','Microsoft_splits_faq.html'],
                '2019-2020 is cached independent-source coverage, not an approved sample period or proven continuous Nasdaq eligibility. OHL not prerequisites for close-only engineering.')
    segment('ATVI','2023-10-02','2023-10-12','ACTIVISION:718877:common2023','LOCAL_TERMINAL_CLASS_SUPPORTED',
            ['ATVI_completion'],'Only nearby pre-event vendor bars routed here.USD95 eligible-share right onOct13 is a separate event record, not a fabricated OHLCV row.')
    writejson('price_segments.json',segments);writecsv('close_scale_date_quality.csv',scale)
    writejson('class_bridges.json',[
        dict(lineage_bridge_key='CLASS_BRIDGE:GOOGLE1288776_TO_ALPHABET1652044:'+klass,
             ticker=sym,predecessor_issuer_cik='1288776',successor_issuer_cik='1652044',
             predecessor_class=klass,successor_class=klass,successor_cusip=cusip,
             event_date='2015-10-02',exchange='Nasdaq Global Select',exchange_ratio=1,
             source_id='GOOGLE_reorg',intraday_effective_time='NOT_EXTRACTED',
             rule='Same-class1:1 reorganization only; GOOG/ClassC never joins GOOGL/ClassA by CIK.')
        for sym,klass,cusip in [('GOOG','ClassC','02079K107'),('GOOGL','ClassA','02079K305')]])
    # Independent comparisons reuse cached Yahoo original-derived rows; no new downloads.
    comparison=[]
    base=ROOT.parents[1]/'核查/OSAP_High52_2026-11-30'
    for sym in ['AAPL','MSFT']:
        p=base/(sym+'_daily.csv');register('YAHOO:'+sym,p,scope='prior_real_independent_price_window')
        with p.open() as f:
            for r in csv.DictReader(f):
                d=r['date'][:10]
                if d not in prices[sym]['split']:continue
                a=prices[sym]['split'][d][3];b=float(r['close'])
                comparison.append(dict(symbol=sym,date=d,kibot_split_close=a,yahoo_close=b,
                                       absolute_difference=abs(a-b),relative_difference=abs(a-b)/abs(b),
                                       yahoo_volume=r['volume'],kibot_vendor_raw_volume=prices[sym]['raw'].get(d,[None]*5)[4],
                                       status='DIFFERENCE_MEASURED_NOT_AUCTION_CLOSE_EQUIVALENCE'))
    writecsv('independent_close_date_comparison.csv',comparison)
    comp={}
    for sym in ['AAPL','MSFT']:
        r=[x for x in comparison if x['symbol']==sym];diff=[x['relative_difference'] for x in r]
        comp[sym]=dict(rows=len(r),first_date=min(x['date'] for x in r),last_date=max(x['date'] for x in r),
                       median_relative_difference=statistics.median(diff),max_relative_difference=max(diff),
                       days_above_0_001=sum(x>.001 for x in diff),
                       interpretation='Difference threshold is diagnostic only. Yahoo and Kibot closes and volume may use different auction/consolidation/share bases.')
    writejson('independent_close_summary.json',comp)
    # Field/date routing uses close only. High/low defects cannot veto this field.
    scale_index={(r['segment_id'],r['date']):r for r in scale}
    comp_index={(r['symbol'],r['date']):r for r in comparison}
    route_counts=Counter()
    with gzip.open(DER/'close_date_routes.csv.gz','wt',newline='') as f:
        fields=['segment_id','ticker','date','mode','class_episode_key','lineage_bridge_key','close','close_numeric_valid',
                'source_sha256','routing_state','reason','independent_relative_difference',
                'continuous_membership_verified','allowed_use']
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader()
        for seg in segments:
            sym=seg['ticker']
            for mode,series in prices[sym].items():
                for d,v in sorted(series.items()):
                    if not seg['start_date']<=d<=seg['end_date']:continue
                    valid=math.isfinite(v[3]) and v[3]>0
                    sr=scale_index.get((seg['segment_id'],d))
                    state='CONDITIONAL_ENGINEERING_ONLY';reason='Class/date continuity assumption and source price convention retained'
                    if seg['close_feature_status']=='EXCLUDE_FROM_NAMED_COMMON_CLASS':
                        state='EXCLUDE_FROM_NAMED_CLASS';reason=seg['identity_status']
                    elif seg['identity_status']=='WAIT_BOUNDARY_ISSUER_EPISODE':
                        state='WAIT_BOUNDARY_ISSUER_EPISODE';reason='Daily bar spans event date; no exact effective time/session evidence'
                    elif not valid:state='QUARANTINE_CLOSE_NUMERIC';reason='Nonpositive/nonfinite close'
                    elif mode in ['raw','split'] and sr and not sr['scale_check_pass']:
                        state='WAIT_CLOSE_SCALE_RESIDUAL';reason='Expected action-scale mismatch; no automatic correction'
                    elif mode=='full':state='WAIT_TOTAL_RETURN_CONVENTION';reason='No complete dividend/economic-rights verification for full adjustment'
                    c=comp_index.get((sym,d),{})
                    if seg['identity_status']=='CONDITIONAL_VENDOR_PREDECESSOR_MAPPING' and state=='CONDITIONAL_ENGINEERING_ONLY':
                        state='WAIT_VENDOR_ALIAS_MAPPING';reason='Public tickerTORC but archived requestACET; unit agreement cannot prove identity'
                    route_counts[state]+=1
                    w.writerow(dict(segment_id=seg['segment_id'],ticker=sym,date=d,mode=mode,
                      class_episode_key=seg['class_episode_key'],lineage_bridge_key=seg.get('lineage_bridge_key',''),close=v[3],close_numeric_valid=valid,
                      source_sha256=sources[f'PRICE:{sym}:{mode}']['sha256'],routing_state=state,reason=reason,
                      independent_relative_difference=c.get('relative_difference','') if mode=='split' else '',
                      continuous_membership_verified=False,
                      allowed_use='data_parser_and_field_preparation_only_no_formal_factor_test'))
    # Route every requested code; retain source-v2 hint, never promote hint to eligibility.
    candidates=json.loads((OLD/'derived/price_candidates.json').read_text())
    with (OLD/'derived/current_master_candidates.csv').open() as f:master={r['Symbol']:r for r in csv.DictReader(f)}
    cross={r['symbol']:r for r in json.loads((OLD/'derived/cross_mode_quality.json').read_text())['checks']}
    with (OLD/'derived/price_coverage.csv').open() as f:cov=list(csv.DictReader(f))
    coverage=[]
    for sym in sorted(candidates):
        m=master.get(sym,{});series=[r for r in cov if r['symbol']==sym];ss=[r for r in segments if r['ticker']==sym]
        coverage.append(dict(ticker_request=sym,request_scope='CURRENT_CANDIDATE' if sym in master else 'HISTORICAL_DIAGNOSTIC',
                             current_class_hint_v2=m.get('security_type_text_hint',''),current_cik_candidates=m.get('SEC_current_ciks',''),
                             series_count=len(series),rows_across_three_modes=sum(int(r['rows']) for r in series),
                             first_vendor_date=min(r['first_date'] for r in series),last_vendor_date=max(r['last_date'] for r in series),
                             source_cross_mode_engineering_status=cross[sym]['engineering_status'],
                             case_segments=len(ss),case_segment_ids=';'.join(r['segment_id'] for r in ss),
                             historical_eligibility='LOCAL_EVENT_OBSERVATIONS_ONLY' if ss else 'NOT_VERIFIED',
                             continuous_qualification_verified=False,
                             close_engineering='CASE_ROUTING_CONDITIONS' if ss else 'REQUIRES_CLASS_AND_DATE_ROUTING',
                             close_formal_factor_test='NOT_AUTHORIZED_NOT_RUN',
                             volume_use='WAIT_SHARE_BASIS_AND_CONSOLIDATED_SCOPE',
                             total_return_use='WAIT_ACTION_RIGHTS_FOR_USED_INTERVAL'))
    assert len(coverage)==4315 and sum(r['series_count'] for r in coverage)==12945
    writecsv('all_4315_identity_price_coverage.csv',coverage)
    gaps=[]
    for sym in ['ACT','ACET']:
        for mode,series in prices[sym].items():
            ds=sorted(series)
            for a,b in zip(ds,ds[1:]):
                delta=(datetime.fromisoformat(b)-datetime.fromisoformat(a)).days
                if delta>10:gaps.append(dict(symbol=sym,mode=mode,previous_date=a,next_date=b,calendar_days=delta,interpretation='vendor_series_gap_not_a_delisting_effective_date'))
    writecsv('vendor_long_gaps.csv',gaps)
    for row in sources.values():
        row['access_status']='LOCAL_REUSE' if 'downloaded_at_utc' not in row else 'PUBLIC_WITHOUT_NEW_ACCOUNT'
        row['license_scope']='Public access verified or prior local evidence reused; redistribution/commercial reuse permission not inferred. Refer to frozen source-license reports.'
        row['historical_available_time_status']='EXACT_SEC_ACCEPTANCE_ANCHOR' if row['available_at_utc'] else 'EXACT_HISTORICAL_PUBLICATION_CLOCK_NOT_ESTABLISHED'
    writejson('source_registry.json',list(sources.values()))
    writejson('quality_summary.json',dict(observations=len(obs),price_segments=len(segments),
               downloaded_originals=sum(r['status']=='downloaded' for r in ledger),failed_requests=[{k:r[k] for k in ['label','url','error']} for r in ledger if r['status']=='failed'],
               coverage_codes=len(coverage),coverage_series=sum(r['series_count'] for r in coverage),
               rows_in_accepted_source_coverage=sum(r['rows_across_three_modes'] for r in coverage),
               case_codes=sorted(prices),without_case_segments=sum(r['case_segments']==0 for r in coverage),
               proven_continuous_qualification_intervals=0,
               scale_diagnostic_rows=len(scale),scale_diagnostic_failed=sum(not r['scale_check_pass'] for r in scale),
               close_date_route_counts=dict(route_counts),
               independent_comparison=comp,source_count=len(sources),
               warning='No count denotes confirmed historical Nasdaq common stocks; no factor validity test or portfolio return performed.'))

if __name__=='__main__':main()
