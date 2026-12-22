"""Replay the bounded Citigroup value screen using the existing 05/01 time gate."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, ROUND_DOWN
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import sys

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
sys.path.insert(0,str(RESEARCH))
from real_handoff import NY, digest, ny_moment, p1, stamp, utc, visible_version

SOURCES_SHA = 'fb998181b9e9c252519ce9e2fd7d25d675f8b7806e6aa43f03d8636ebba127db'
POLICY_SHA = 'f7797138483bfc4fd5e9c8124ddb911839d4632d38afe7aaecb089b13f690ea9'
MANIFEST_SHA = '9f9c92ae83fa28099daae97a2ffc5ffe9499013acf0a112e0c2bc9b01242ee19'
CENT = Decimal('0.01')


def checked_read(path, expected):
    raw = path.read_bytes()
    p1.require(sha256(raw).hexdigest() == expected, 'FILE_HASH_MISMATCH:' + path.name)
    return raw


def price(value, rounding=None):
    return str(Decimal(value).quantize(CENT,rounding=rounding))


def ratio(numerator, denominator):
    return str((Decimal(numerator)/Decimal(denominator)).quantize(Decimal('0.0001')))


def pdf_metrics(path):
    result = subprocess.run(['pdftotext','-layout',str(path),'-'],capture_output=True,text=True,check=True)
    text = result.stdout
    if path.name == 'jpm_q3.pdf':
        tbv, = re.findall(r'tangible book value per share\d* of\s*\$([\d.]+)',text,re.I)
        rotce, = re.findall(r'and an ROTCE of ([\d.]+)%',text)
        return dict(tangible_book_value_per_share_usd=tbv,rotce_pct=rotce)

    def cells(label):
        match, = re.findall(r'^\s*'+label+r'\s+([^\n]+)',text,re.M)
        return re.findall(r'[\d,.]+',match)

    tbv = cells(r'Tangible Book Value Per Share')[0]
    tce = cells(r'Tangible Common Equity \(TCE\)')[0].replace(',','')
    shares = cells(r'Common Shares Outstanding \(CSO\)')[0].replace(',','')
    headline = re.search(r'^\s*Total cost of credit\s+([\d,]+)\s+([\d,]+)\s+([\d,]+)',text,re.M)
    rotce = re.search(r'^\s*Return on average tangible common equity \(RoTCE\)\s+([\d.]+)%',text,re.M)
    cost, previous, year_ago = (int(v.replace(',','')) for v in headline.groups())
    return dict(tangible_book_value_per_share_usd=tbv,tangible_common_equity_usd_millions=tce,
                common_shares_outstanding_millions=shares,rotce_pct=rotce[1],
                cost_of_credit_usd_millions=cost,prior_quarter_cost_of_credit_usd_millions=previous,
                year_ago_cost_of_credit_usd_millions=year_ago)


def run():
    checks = []

    def check(condition,name):
        p1.require(condition,name)
        checks.append(name)

    sources = json.loads(checked_read(HERE/'sources.json',SOURCES_SHA))
    policy = json.loads(checked_read(HERE/'valuation_policy.json',POLICY_SHA))
    manifest = json.loads(checked_read(HERE/'captured/manifest.json',MANIFEST_SHA))
    captured = manifest['captured_at']
    files = {n:checked_read(HERE/'captured'/n,r['sha256']) for n,r in manifest['files'].items()}
    check(len(files)==8 and all(row['status']==200 for row in manifest['files'].values()),
          'eight actual public HTTP responses and payload hashes')
    facts = {key:pdf_metrics(HERE/'captured'/f'{key}.pdf') for key in sources['documents']}
    for key in ('c_q2','c_q3','c_q4'):
        d = facts[key]
        check(price(Decimal(d['tangible_common_equity_usd_millions'])/Decimal(d['common_shares_outstanding_millions'])) ==
              d['tangible_book_value_per_share_usd'], f'{key} printed TBV recomputes from appendix period-end equity and shares')
    old, cite, nextq, peer = (facts[key] for key in ('c_q2','c_q3','c_q4','jpm_q3'))
    check(tuple(d['tangible_book_value_per_share_usd'] for d in (old,cite,nextq,peer)) ==
          ('87.53','89.67','89.34','96.42'), 'four known tangible book value print anchors')
    check((cite['rotce_pct'],cite['cost_of_credit_usd_millions'],cite['year_ago_cost_of_credit_usd_millions'],
           nextq['rotce_pct'],peer['rotce_pct']) == ('7.0',2675,1840,'6.1','19'), 'contemporaneous counter-evidence reconciles')

    def daily_chart(filename,symbol,expected_dates):
        obj, = json.loads(files[filename+'.json'],parse_float=Decimal)['chart']['result']
        meta = obj['meta']
        check((meta['symbol'],meta['instrumentType'],meta['fullExchangeName'],meta['currency'],
               meta['exchangeTimezoneName'],meta['dataGranularity']) ==
              (symbol,'EQUITY','NYSE','USD','America/New_York','1d'), filename+' security and USD daily units')
        q = obj['indicators']['quote'][0]
        adj = obj['indicators']['adjclose'][0]['adjclose']
        rows = {}
        for i,epoch in enumerate(obj['timestamp']):
            local = datetime.fromtimestamp(epoch,timezone.utc).astimezone(NY)
            o,h,l,c = (q[key][i] for key in ('open','high','low','close'))
            check(0<l<=min(o,c)<=max(o,c)<=h and local.strftime('%H:%M')=='09:30',filename+' bar '+str(local.date()))
            close_at = ny_moment(local.date(),'16:00:00')
            rows[str(local.date())] = dict(session_date=str(local.date()),vendor_bar_label_utc=stamp(local),
                scheduled_regular_close_at_utc=stamp(close_at),
                model_available_at_utc=stamp(close_at+timedelta(minutes=sources['price']['release_lag_minutes_after_session_close'])),
                open_usd=price(o),close_usd=price(c),adjclose_usd_diagnostic_excluded=price(adj[i]),
                currency='USD', price_field='indicators.quote',purpose='valuation_reference_only',
                source_url=manifest['files'][filename+'.json']['url'],historical_exact_availability_at_utc=None)
        check(list(rows)==expected_dates,filename+' unique scheduled session labels')
        return rows

    july = daily_chart('c_q2_daily','C',['2024-07-12'])['2024-07-12']
    october = daily_chart('c_q3_daily','C',['2024-10-14','2024-10-15','2024-10-16'])
    comparison = daily_chart('jpm_daily','JPM',['2024-10-15'])['2024-10-15']
    jan = daily_chart('c_q4_daily','C',['2025-01-14','2025-01-15'])
    close = october['2024-10-15']
    check((july['close_usd'],close['close_usd'],comparison['close_usd'],october['2024-10-16']['open_usd']) ==
          ('64.52','62.64','222.39','63.44'), 'narrow historical close/open price anchors')
    check(close['close_usd']!=close['adjclose_usd_diagnostic_excluded'], 'raw quote close differs from adjusted series and is selected')
    check(close['model_available_at_utc']==comparison['model_available_at_utc'],'same close and availability basis for NYSE peers')

    c_id = sources['security']['instrument_id']
    jpm_id = sources['peer']['instrument_id']

    def version(key, instrument, family, revision, public, available, payload):
        return {'id':key,'data':{'instrument_id':instrument,'document_id':family,'revision':revision,
                    'published_at':public,'available_at':available,'effective_at':available,
                    'ingested_at':captured,'payload':payload}}

    release_rows = []
    for key,instrument,family,revision in (('c_q2',c_id,'CITI_EARNINGS',1),('c_q3',c_id,'CITI_EARNINGS',2),
                                           ('c_q4',c_id,'CITI_EARNINGS',3),('jpm_q3',jpm_id,'JPM_EARNINGS',1)):
        doc = sources['documents'][key]
        public = datetime.fromisoformat(doc['published_minute_et'])
        modification = datetime.fromisoformat(doc.get('observed_version_modified_minute_et',doc['published_minute_et']))
        available = datetime.fromisoformat(doc['conservative_available_et'])
        check(public<=modification<available==modification+timedelta(minutes=1) and
              available.utcoffset()==available.astimezone(NY).utcoffset(),key+' validated ET offset and minute gate')
        release_rows.append(version(key,instrument,family,revision,stamp(public),stamp(available),
                                     {**facts[key],**doc,'exact_public_timestamp':None}))
    prices = [('c_july_close',c_id,'CITI_Q2_MARK',1,july),('c_oct_prior_close',c_id,'CITI_Q3_MARK',1,october['2024-10-14']),
              ('c_oct_event_close',c_id,'CITI_Q3_MARK',2,close),('jpm_oct_event_close',jpm_id,'JPM_Q3_MARK',1,comparison),
              ('c_oct_next_session',c_id,'CITI_NEXT_SESSION_REVIEW',1,october['2024-10-16']),
              ('c_jan_prior_close',c_id,'CITI_PRE_RENEWAL_MARK',1,jan['2025-01-14']),
              ('c_jan_event_review',c_id,'CITI_NEXT_REPORT_REVIEW',1,jan['2025-01-15'])]
    rows = release_rows+[version(key,isec,family,rank,None,payload['model_available_at_utc'],payload)
                         for key,isec,family,rank,payload in prices]
    families = sorted({r['data']['document_id'] for r in rows})

    def publish(cutoff, usage='historical_research'):
        visible = {}
        for family in families:
            group = [r for r in rows if r['data']['document_id']==family]
            try:
                row_id = visible_version(group,cutoff,usage)
            except p1.Rejection as error:
                if str(error)!='EVIDENCE_UNAVAILABLE':
                    raise
                continue
            visible[family] = next(r for r in group if r['id']==row_id)
        snapshot = dict(publisher='05',purpose='bounded_public_historical_research',as_of=cutoff,
                        usage=usage, source_capture_at=captured, evidence=visible, execution_eligible=False)
        return {**snapshot,'snapshot_sha256':digest(snapshot)}

    q3_available = next(r['data']['available_at'] for r in release_rows if r['id']=='c_q3')
    refresh_at = next(r['data']['available_at'] for r in release_rows if r['id']=='c_q4')
    first_at = close['model_available_at_utc']
    before_q3 = publish(stamp(utc(q3_available)-timedelta(microseconds=1)))
    q3_live = publish(q3_available)
    no_new_close = publish(stamp(utc(first_at)-timedelta(microseconds=1)))
    first, before_refresh, refresh = (publish(x) for x in (first_at,stamp(utc(refresh_at)-timedelta(microseconds=1)),refresh_at))
    check(before_q3['evidence']['CITI_EARNINGS']['id']=='c_q2' and q3_live['evidence']['CITI_EARNINGS']['id']=='c_q3',
          'Q3 facts become eligible only at the guarded announcement boundary')
    check(no_new_close['evidence']['CITI_Q3_MARK']['id']=='c_oct_prior_close' and
          'JPM_Q3_MARK' not in no_new_close['evidence'] and
          first['evidence']['CITI_Q3_MARK']['id']=='c_oct_event_close', 'price gates exclude same day close until post-close buffer')
    check(before_refresh['evidence']['CITI_EARNINGS']['id']=='c_q3' and refresh['evidence']['CITI_EARNINGS']['id']=='c_q4'
          and 'CITI_NEXT_REPORT_REVIEW' not in refresh['evidence'], 'next report invalidates old anchor before its same day price')
    check(publish(stamp(utc(captured)-timedelta(microseconds=1)),'replay')['evidence']=={} and
          bool(publish(captured,'replay')['evidence']), 'local frozen intake clock independent of historical coverage')
    check('CITI_NEXT_SESSION_REVIEW' not in first['evidence'] and
          'CITI_NEXT_SESSION_REVIEW' in publish(october['2024-10-16']['model_available_at_utc'])['evidence'],
          'next-session bar available only as later retrospective review')

    c_tbv = cite['tangible_book_value_per_share_usd']
    coe = Decimal(policy['cost_of_equity'])
    base_return = Decimal(cite['rotce_pct'])/100
    cap = price(Decimal(c_tbv)*base_return/coe,ROUND_DOWN)
    sample_price_pass = Decimal(close['close_usd'])<=Decimal(cap)
    session_open = stamp(ny_moment(date(2024,10,16),'09:30:00'))
    nominal_expiry = stamp(ny_moment(utc(first_at).astimezone(NY).date()+timedelta(days=policy['maximum_evidence_window_days']),
                                     '16:00:00'))
    check(first_at<session_open<refresh_at<nominal_expiry== '2025-01-23T21:00:00Z', 'real next quarterly report ends the planned research window early')
    check(cap=='62.76' and sample_price_pass and Decimal(october['2024-10-16']['open_usd'])>Decimal(cap),
          'same-day reference fits case ceiling, historical next open reference exceeds it')
    card = dict(publisher='01',purpose=first['purpose'],path='value',policy_id=policy['id'],instrument_id=c_id,
                symbol='C',exchange_mic='XNYS',currency='USD',eligible_case=True,decision='candidate',
                decision_at=first_at,planned_first_followup_open=session_open,valid_until=nominal_expiry,
                snapshot_sha256=first['snapshot_sha256'], reported_close_usd=close['close_usd'],
                case_buy_price_cap=cap,buy_price_cap=None, executable_quote_usd=None,execution_eligible=False,order_target=None,
                supporting_evidence=['CURRENT_TBV_ABOVE_PRIOR_QUARTER','REPORTED_CLOSING_REFERENCE_WITHIN_RESEARCH_CEILING'],
                counter_evidence=['ANNUALIZED_QUARTER_ROTCE_DOWN_TO_7_PERCENT','CREDIT_COST_UP_45_PERCENT_YEAR_ON_YEAR',
                                  'DIFFERENT_PEER_PROFITABILITY_AND_BUSINESS_MIX'],
                invalidation_rule='new_comparable_filing_or_material_correction_or_deadline',
                evidence_ids={key:r['id'] for key,r in first['evidence'].items()})
    card['card_id'] = digest(card)
    continued = {**card,'snapshot_sha256':refresh['snapshot_sha256'],'decision':'watch','decision_at':refresh_at,
                 'valid_until':None,'case_buy_price_cap':None,'reported_close_usd':None,'planned_first_followup_open':None,
                 'supporting_evidence':['NEW_QUARTER_FINANCIAL_ANCHOR_REQUIRES_REVIEW'],
                 'counter_evidence':['TBV_PER_SHARE_LOWER','ANNUALIZED_QUARTER_ROTCE_LOWER'],
                 'evidence_ids':{key:r['id'] for key,r in refresh['evidence'].items()}}
    del continued['card_id']
    continued['card_id']=digest(continued)
    transition = dict(action='withdraw',supersedes=card['card_id'],replacement=continued['card_id'],effective_at=refresh_at,
                      cause='new_comparable_reporting_period')
    check(all(k['buy_price_cap'] is None and k['executable_quote_usd'] is None and k['order_target'] is None
              and not k['execution_eligible'] for k in (card,continued)), 'no executable quote or order payload at either revision')
    value = dict(citi_current_close_usd=close['close_usd'],citi_current_tbv_usd=c_tbv,
                 citi_current_price_to_tbv=ratio(close['close_usd'],c_tbv),
                 citi_prior_close_usd=july['close_usd'],citi_prior_price_to_tbv=ratio(july['close_usd'],old['tangible_book_value_per_share_usd']),
                 jpm_same_close_usd=comparison['close_usd'],jpm_same_close_price_to_tbv=ratio(comparison['close_usd'],peer['tangible_book_value_per_share_usd']),
                 conditional_cap_usd=cap,margin_to_cap_usd=price(Decimal(cap)-Decimal(close['close_usd'])),
                 next_session_open_reference_usd=october['2024-10-16']['open_usd'],
                 next_session_reference_above_cap_usd=price(Decimal(october['2024-10-16']['open_usd'])-Decimal(cap)),
                 normalized_return_sensitivity={r:price(Decimal(c_tbv)*Decimal(r)/100/coe,ROUND_DOWN)
                                                for r in policy['normalized_return_sensitivity_pct']},
                 equity_cost_sensitivity={r:price(Decimal(c_tbv)*base_return/Decimal(r),ROUND_DOWN)
                                          for r in policy['cost_of_equity_sensitivity']})
    return dict(status='PASS_VALUE_REPLAY_EXECUTION_UNVERIFIED',case=sources['case'],local_source_capture_at=captured,
                source_sha256=SOURCES_SHA,policy_sha256=POLICY_SHA,manifest_sha256=MANIFEST_SHA,assumptions=policy,
                security=sources['security'],peer=sources['peer'],checks_passed=len(checks),checks=checks,
                valuation=value,snapshots={'initial':first,'before_refresh':before_refresh,'refresh':refresh},
                cards={'initial':card,'refresh':continued},transition=transition,
                ex_post_next_open=october['2024-10-16'],execution_missing=sources['price']['required_for_execution'])


if __name__=='__main__':
    print(json.dumps(run(),ensure_ascii=False,indent=2))
