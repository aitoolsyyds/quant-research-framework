"""Run the archived NVIDIA event through the project's as-of evidence primitive."""
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
sys.path.insert(0, str(RESEARCH))
from real_handoff import digest, ny_moment, p1, stamp, utc, visible_version

OBSERVATIONS_SHA = 'b118c4880b56f9f67cb4287b6238244e0599fc02428cebefd18a3b4505619f6b'
CAPTURE_SHA = 'be3f7f29cf51bd41f8d763059288f3074ae3c157cd9af45596732dff6b6364f2'


def read(path, sha):
    raw = path.read_bytes()
    p1.require(sha256(raw).hexdigest() == sha, 'SOURCE_BINDING_MISMATCH:' + path.name)
    return json.loads(raw)


def cent(number):
    return str(Decimal(number).quantize(Decimal('.01')))


def change_pct(new, baseline):
    return cent((Decimal(new) / Decimal(baseline) - 1) * 100)


def main():
    checks = []

    def check(condition, name):
        p1.require(condition, name)
        checks.append(name)

    s = read(HERE/'public_observations.json', OBSERVATIONS_SHA)
    capture = read(HERE/'captured_basis/manifest.json', CAPTURE_SHA)
    intake = {Path(file).stem:read(HERE/'captured_basis'/file, sha)
              for file,sha in capture['files'].items()}
    recorded = capture['captured_at_utc']
    identity, news, preview, auction, session = (s[n] for n in ('security','announcement','preview','auction','session'))
    check(len(intake) == 6 and all(e['source']['status'] == 200 for e in intake.values()),
          'six direct public source requests returned HTTP 200')
    sec = intake['sec']['payload']
    check(int(identity['cik']) == int(sec['cik']) and identity['symbol'] in sec['tickers']
          and 'Nasdaq' in sec['exchanges'] and sec['filing']['form'] == '8-K'
          and sec['filing']['primaryDocument'] == 'nvda-20261117.htm'
          and sec['filing']['accessionNumber'] == news['accession'], 'issuer and dated SEC filing match stock identity')
    check(stamp(utc(sec['filing']['acceptanceDateTime'])) == news['sec_accepted_at_utc'], 'SEC exact time confirmed')
    published, accepted, available = map(utc, (news['public_wire_display_minute_utc'], news['sec_accepted_at_utc'],
                                               news['research_available_at_utc']))
    check(published < accepted < available == published + timedelta(minutes=1), 'wire minute, SEC second, research boundary distinct')
    preview_direct = intake['preview']['payload']
    check(all(preview[k] == preview_direct[k] for k in ('displayed_date','eps_usd','revenue_usd_bn')) and
          utc(preview['research_available_at_utc']) == datetime.fromisoformat(preview['displayed_date']).replace(
              tzinfo=timezone.utc) + timedelta(days=2) < published,
          'dated pre-announcement forecast uses conservative day guard without exact time')
    adjusted = s['adjusted_preview']
    adjusted_direct = intake['adjusted_preview']['payload']
    comparison_at = utc(adjusted['research_available_at_utc'])
    check(adjusted['adjusted_eps_usd'] == adjusted_direct['adjusted_eps_usd'] == preview['eps_usd'] and
          adjusted['published_at_utc'] == stamp(datetime.fromisoformat(adjusted_direct['published_at'])) and
          adjusted['modified_at_utc'] == stamp(datetime.fromisoformat(adjusted_direct['modified_at'])) and
          utc(adjusted['published_at_utc']) < comparison_at == utc(adjusted['modified_at_utc']) < published,
          'publisher confirms adjusted EPS and exact modified timestamp before public announcement')
    check('$2.70 and $2.68' in intake['issuer']['payload']['verified_markers'] and
          '$115.8 billion' in intake['issuer']['payload']['verified_markers'], 'issuer EPS and revenue markers verified')
    day = datetime.fromisoformat(session['date']).date()
    session_open, session_close, preparation = [stamp(ny_moment(day, session[k])) for k in (
        'regular_open_et','regular_close_et','research_auction_preparation_cutoff_et')]
    check(available < utc(preparation) < utc(session_open) < utc(session_close) < utc(recorded),
          'next session, preparation cutoff and actual intake ordered')

    def chart(kind, granularity):
        data, = intake[kind]['payload']['chart']['result']
        meta = data['meta']
        check((meta['symbol'],meta['currency'],meta['instrumentType'],meta['fullExchangeName'],
               meta['exchangeTimezoneName'],meta['dataGranularity']) ==
              ('NVDA','USD','EQUITY','NasdaqGS','America/New_York',granularity), kind + ' security, USD and bars match')
        times = [stamp(datetime.fromtimestamp(t,timezone.utc)) for t in data['timestamp']]
        check(times == sorted(set(times)), kind + ' increasing unique bar labels')
        q = data['indicators']['quote'][0]
        check(all(0 < Decimal(lo) <= min(Decimal(o),Decimal(c)) <= max(Decimal(o),Decimal(c)) <= Decimal(hi)
                  for o,c,lo,hi in zip(q['open'],q['close'],q['low'],q['high'],strict=True)), kind + ' OHLC bounds')
        return times, q

    daily_times, daily = chart('yahoo_daily','1d')
    minute_times, minute = chart('yahoo_open_minutes','1m')
    check(daily_times == ['2026-11-17T14:30:00Z', session_open] and minute_times[0] == session_open,
          'next-day daily and minute bar labels agree with Nasdaq regular session')
    last_close, close, daily_open, minute_open = map(cent,(daily['close'][0],daily['close'][1],daily['open'][1],minute['open'][0]))
    cross = auction['reported_opening_price_usd']
    check((last_close,close,daily_open,minute_open,cross,auction['reported_opening_volume_shares']) ==
          ('155.46','150.96','159.19','159.19','159.23',4576207), 'raw bar values and published cross kept distinct')
    blockers = ('native_itch_message','historical_event_timestamp_utc','historical_feed_receive_time_utc',
                'native_exchange_match_number','historical_nbbo','historical_display_size')
    check(all(auction[key] is None for key in blockers), 'no inferred trade time, native event, or bid/ask')
    prices = dict(reported_cross=auction, prior_close_usd=last_close, session_close_usd=close,
                  yahoo_daily_open_usd=daily_open, yahoo_first_minute_open_usd=minute_open,
                  yahoo_first_minute_bar_label_utc=minute_times[0],
                  yahoo_first_minute_total_volume=minute['volume'][0],
                  reported_cross_vs_prior_close_pct=change_pct(cross,last_close),
                  close_vs_reported_cross_pct=change_pct(close,cross), close_vs_prior_close_pct=change_pct(close,last_close),
                  permitted_use='retrospective_reference_only', executable_quote_usd=None)

    def row(document, available_at, public, payload):
        return {'id':'NVDA-' + document, 'data':dict(document_id=document, revision=1,
                instrument_id=identity['instrument_id'], published_at=public, available_at=available_at,
                effective_at=available_at, ingested_at=recorded, payload=payload)}

    rows = [row('PREVIEW',preview['research_available_at_utc'],None,preview),
            row('ADJUSTED_PREVIEW',adjusted['research_available_at_utc'],adjusted['published_at_utc'],adjusted),
            row('ISSUER_RELEASE',news['research_available_at_utc'],news['public_wire_display_minute_utc'],news),
            row('SECURITY',news['research_available_at_utc'],None,identity),
            row('PRICE_REVIEW',recorded,None,prices)]

    def ids(moment, purpose='historical_research'):
        accepted = []
        for r in rows:
            try:
                accepted.append(visible_version([r], moment, purpose))
            except p1.Rejection as e:
                if str(e) != 'EVIDENCE_UNAVAILABLE':
                    raise
        return accepted

    before = stamp(available-timedelta(microseconds=1))
    offsets = [stamp(comparison_at-timedelta(microseconds=1)), stamp(comparison_at), before,
               news['research_available_at_utc'],preparation,session_open,session_close,recorded]
    snapshots = {cutoff:ids(cutoff) for cutoff in offsets}
    check(snapshots[offsets[0]] == ['NVDA-PREVIEW'] and
          snapshots[offsets[1]] == ['NVDA-PREVIEW','NVDA-ADJUSTED_PREVIEW'],
          'adjusted preview first appears at publication version boundary')
    check(snapshots[before] == ['NVDA-PREVIEW','NVDA-ADJUSTED_PREVIEW'] and
          snapshots[news['research_available_at_utc']] ==
          ['NVDA-PREVIEW','NVDA-ADJUSTED_PREVIEW','NVDA-ISSUER_RELEASE','NVDA-SECURITY'],
          'release and security evidence appear at guarded boundary')
    check(all('NVDA-PRICE_REVIEW' not in snapshots[key] for key in offsets[:-1]) and
          'NVDA-PRICE_REVIEW' in snapshots[recorded], 'all retrospective price fields barred from historical decisions')
    check(ids(stamp(utc(recorded)-timedelta(microseconds=1)), 'replay') == [] and
          ids(recorded,'replay') == snapshots[recorded], 'actual local intake known only at intake boundary')
    forecast = Decimal(adjusted['adjusted_eps_usd'])
    actual = Decimal(news['eps_non_gaap_usd'])
    surprise_pct = change_pct(actual,forecast)
    gap_usd = cent(actual - forecast)
    check((gap_usd,surprise_pct,prices['reported_cross_vs_prior_close_pct'],prices['close_vs_reported_cross_pct'],
           prices['close_vs_prior_close_pct']) == ('0.21','8.50','2.43','-5.19','-2.89'), 'independent numerical checkpoints agree')
    snapshot = dict(publisher='05',purpose='bounded_public_historical_research',source_observations_sha256=OBSERVATIONS_SHA,
                    public_capture_manifest_sha256=CAPTURE_SHA,captured_at_utc=recorded,security=identity,versions=rows,
                    reconstruction_cutoffs=snapshots, actual_local_reception_requires_replay_clock=True)
    card = dict(publisher='01',purpose=snapshot['purpose'],path='short_term',instrument_id=identity['instrument_id'],
                symbol=identity['symbol'],policy_id='NVDA_FY2027_Q3_ONE_SESSION_RESEARCH_V1',
                decision='insufficient_evidence', decision_at=news['research_available_at_utc'],local_intake_at=recorded,
                evidence_ids=snapshots[news['research_available_at_utc']], snapshot_sha256=digest(snapshot),
                currency='USD', estimated_eps_usd=adjusted['adjusted_eps_usd'],
                estimate_source='NVDA-ADJUSTED_PREVIEW', adjusted_diluted_eps_usd=news['eps_non_gaap_usd'],
                source_specific_surprise_usd=gap_usd, source_specific_surprise_pct=surprise_pct,
                supporting_evidence=['PUBLIC_QUARTERLY_EPS_PREVIEW_BEAT','PUBLIC_REVENUE_PREVIEW_BEAT'],
                counter_evidence=['NEXT_QUARTER_NON_GAAP_MARGIN_GUIDANCE_LOWER','GUIDANCE_EXCLUDES_CHINA_DATACENTER_COMPUTE'],
                research_valid_until=session_close, planned_review_session_open=session_open,
                research_preparation_cutoff=preparation, research_window_status_at_intake='expired',
                invalidation_rules=['WITHDRAW_IF_QUALIFYING_EPS_OR_IDENTITY_CORRECTED','NO_ENTRY_WITHOUT_VALID_EVENT_OR_QUOTE_BY_REVIEW_WINDOW',
                                    'CLOSE_RESEARCH_WINDOW_AT_FIRST_REGULAR_SESSION_CLOSE'],
                reason_codes=['NO_NATIVE_XNAS_OPENING_EVENT_TIMESTAMP_OR_MATCH_ID','NO_POINT_IN_TIME_EXECUTABLE_QUOTE'],
                execution_eligible=False, executable_quote_usd=None, buy_price_cap=None, case_buy_price_cap=None,
                valid_until=None, order_target=None, can_create_execution_target=False)
    card['card_id'] = digest(card)
    check(card['order_target'] is None and card['buy_price_cap'] is None and not card['execution_eligible'],
          'evidence could not enter the order path')
    volume = dict(status='PASS_RESEARCH_REPLAY_EXECUTION_UNVERIFIED', checks=checks, checks_passed=len(checks),
                  snapshot={**snapshot,'snapshot_sha256':digest(snapshot)}, card=card,
                  price_review=prices, receipt_scope='isolated_archived_temporary_intake')
    print(json.dumps(volume,ensure_ascii=False,indent=2))


if __name__ == '__main__':
    main()
