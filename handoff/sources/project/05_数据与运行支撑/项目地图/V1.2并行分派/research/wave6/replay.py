"""Replay the two historical announcements with public preview and price evidence."""
import argparse
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from hashlib import sha256
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
FROZEN_INPUT_SHA = '2f64b47196306e08843afb09101a17d000cfd6307bdf1a26ae48a58b751a6f7f'
PUBLIC_SOURCES_SHA = 'eed10af38e3b0d6669cfa04e0c0467f558b8f2a7855aa0f8f8ea57ead16dd5ee'
DAYS = {'preliminary': '2024-11-25', 'final': '2024-12-11'}
CENT = Decimal('0.01')


class Replay:
    def __init__(self, capture_dir):
        self.checks = []
        self.manifest = self.read(capture_dir / 'manifest.json')
        self.responses = {
            key: self.read(capture_dir / entry['file'], entry['sha256'])
            for key, entry in self.manifest['requests'].items()
        }
        self.sources = self.read(HERE / 'public_sources.json', PUBLIC_SOURCES_SHA)
        self.packet = self.read(RESEARCH / 'run/input.json', FROZEN_INPUT_SHA)
        module = spec_from_file_location('v12_existing_research', RESEARCH / 'real_handoff.py')
        self.prior = module_from_spec(module)
        module.loader.exec_module(self.prior)
        self.check(self.sources['instrument_id'] == self.packet['instrument_id'], 'same security')
        self.releases = {
            row['data']['payload']['phase']: row for row in self.packet['versions']
            if row['data']['document_id'] == 'Q3_2024_DISCLOSURE'
        }
        self.sessions = {row['date']: row for row in self.packet['sessions']}

    def check(self, condition, name):
        if not condition:
            raise ValueError(name)
        self.checks.append(name)

    def read(self, path, expected=None):
        content = path.read_bytes()
        if expected is not None:
            self.check(sha256(content).hexdigest() == expected, 'hash ' + path.name)
        return json.loads(content, parse_float=Decimal)

    def as_of(self, instant):
        cutoff = self.prior.utc(instant)
        day = str(cutoff.astimezone(self.prior.NY).date())
        in_scope = min(self.sessions) <= day <= max(self.sessions)
        active = None
        if in_scope:
            source = self.prior.publish(self.packet, self.packet['input_sha256'],
                                        instant, 'historical_research')
            active = source['evidence'].get('Q3_2024_DISCLOSURE')
        previews = [row['id'] for row in self.sources['estimates']
                    if row['use'] == 'public_preview'
                    and self.prior.utc(row['public_by_conservative_utc']) <= cutoff]
        return dict(as_of_utc=instant, original_05_calendar_scope=in_scope,
                    release_id=active['id'] if active else None,
                    available_public_previews=previews,
                    decision_bar_open_usd=None, execution_eligible=False)

    def chart(self, key):
        response = self.responses[key]['chart']
        self.check(self.manifest['requests'][key]['status'] == 200 and response['error'] is None,
                   key + ' returned a chart')
        record, = response['result']
        meta = record['meta']
        self.check((meta['symbol'], meta['currency'], meta['fullExchangeName'],
                    meta['exchangeTimezoneName'], meta['instrumentType']) ==
                   ('M', 'USD', 'NYSE', 'America/New_York', 'EQUITY'), key + ' identity and currency')
        data = record['indicators']['quote'][0]
        times = [datetime.fromtimestamp(value, timezone.utc) for value in record['timestamp']]
        self.check(times == sorted(set(times)), key + ' strictly increasing bar labels')
        rows = {}
        for index, bar_time in enumerate(times):
            o, h, l, c = (Decimal(data[field][index]) for field in ('open','high','low','close'))
            self.check(0 < l <= min(o, c) <= max(o, c) <= h, key + ' OHLC ' + bar_time.isoformat())
            rows[self.prior.stamp(bar_time)] = (o.quantize(CENT), c.quantize(CENT))
        return meta, rows

    def prices(self, day):
        day_key = 'yahoo_daily_' + day
        meta, daily = self.chart(day_key)
        previous_open_at, open_at = sorted(daily)
        self.check(meta['dataGranularity'] == '1d' and open_at == self.sessions[day]['open_at'],
                   day + ' daily label equals scheduled session open')
        open_price = daily[open_at][0]
        previous_close = daily[previous_open_at][1]
        key = 'nyse_opening_' + day
        self.check(self.manifest['requests'][key]['status'] == 200 and self.responses[key] == [],
                   day + ' NYSE public chart returned zero records')
        minutes = 'yahoo_1m_' + day
        self.check(self.manifest['requests'][minutes]['status'] == 422 and
                   'last 30 days' in self.responses[minutes]['chart']['error']['description'],
                   day + ' public one-minute retention refusal')
        hour = 'yahoo_60m_' + day
        hour_open = None
        if self.manifest['requests'][hour]['status'] == 200:
            hour_meta, hourly = self.chart(hour)
            self.check(hour_meta['dataGranularity'] == '1h' and min(hourly) == open_at,
                       day + ' first regular hourly bucket')
            hour_open = hourly[open_at][0]
            self.check(hour_open == open_price, day + ' daily and hourly opens agree within Yahoo')
        else:
            self.check(self.manifest['requests'][hour]['status'] == 422 and
                       'last 730 days' in self.responses[hour]['chart']['error']['description'],
                       day + ' public hourly retention refusal')
        gap = ((open_price / previous_close - 1) * 100).quantize(CENT)
        return dict(previous_session_close_usd=str(previous_close), daily_open_usd=str(open_price),
                    daily_bar_label_utc=open_at, price_field='indicators.quote.open',
                    historical_open_gap_pct=str(gap), hourly_first_open_usd=(
                        str(hour_open) if hour_open is not None else None),
                    actual_opening_trade_timestamp_utc=None, historical_feed_available_at_utc=None,
                    exact_bid_ask_and_sizes=None, executable_quote_usd=None, price_cap_usd=None,
                    media_report=next(row for row in self.sources['reported_premarket_prices']
                                      if row['session_date'] == day),
                    classification='retrospective_session_open_reference_only')

    def event(self, phase, day):
        release = self.releases[phase]
        data = release['data']
        historical_at = self.prior.utc(data['available_at'])
        publication_minute = self.prior.utc(data['published_at'])
        self.check(historical_at == publication_minute + timedelta(minutes=1), phase + ' issuer minute guard')
        snapshot = self.prior.publish(self.packet, self.packet['input_sha256'],
                                      data['available_at'], 'historical_research')
        stored = self.read(RESEARCH / 'run' / f'05_{phase}.json')
        self.check(snapshot == stored, phase + ' reproduces frozen old 05 snapshot')
        self.prior.verify_hash(stored, 'snapshot_sha256', snapshot['snapshot_sha256'])
        old = self.prior.assess(snapshot, 'short_term')
        self.check(old['decision'] == 'insufficient_evidence' and old['buy_price_cap'] is None,
                   phase + ' old 01 judgment remains gated')
        candidates = [row for row in self.sources['estimates'] if row['intended_event'] == phase
                      and row['use'] == 'public_preview'
                      and self.prior.utc(row['public_by_conservative_utc']) < publication_minute]
        estimate, = candidates
        known = self.prior.utc(estimate['public_by_conservative_utc'])
        review = [self.as_of(self.prior.stamp(instant)) for instant in (
            known - timedelta(microseconds=1), known,
            historical_at - timedelta(microseconds=1), historical_at,
            self.prior.utc(self.sessions[day]['open_at']))]
        self.check(estimate['id'] not in review[0]['available_public_previews'] and
                   estimate['id'] in review[1]['available_public_previews'], phase + ' preview time boundary')
        self.check(release['id'] != review[2]['release_id'] and release['id'] == review[3]['release_id'],
                   phase + ' issuer release boundary')
        self.check(historical_at < self.prior.utc(self.sessions[day]['open_at']),
                   phase + ' issuer evidence before scheduled open')
        actual = data['payload']['adjusted_diluted_eps_usd']
        surprise = str(Decimal(actual) - Decimal(estimate['eps_usd'])) if actual is not None else None
        prices = self.prices(day)
        self.check(all(row['decision_bar_open_usd'] is None and not row['execution_eligible']
                       for row in review), phase + ' no quote backfill into decision')
        return dict(instrument_id=snapshot['instrument_id'], period_end=data['payload']['period_end'],
                    release_id=release['id'], issuer_source=data['source'],
                    issuer_publication_minute_utc=data['published_at'],
                    issuer_research_available_at_utc=data['available_at'],
                    prior_short_card_reason_codes=old['reason_codes'],
                    counter_evidence=old['counter_evidence'], preview=estimate,
                    minutes_from_preview_bound_to_release_minute=int((publication_minute-known).total_seconds())//60,
                    actual_adjusted_diluted_eps_usd=actual, reference_surprise_usd=surprise,
                    prices=prices, as_of_readbacks=review, execution_eligible=False,
                    status='final_eps_missing' if actual is None else 'eps_reference_replayed_execution_unverified')

    def run(self):
        control_key = 'nyse_opening_2026-12-04'
        control = self.responses[control_key]
        self.check(self.manifest['requests'][control_key]['status'] == 200 and bool(control) and
                   all(row['symbol'] == 'M' and row['mic'] == 'XNYS' for row in control),
                   'recent control returned official NYSE opening chart data for M')
        results = {phase: self.event(phase, day) for phase, day in DAYS.items()}
        excluded = [row for row in self.sources['estimates'] if row['use'] == 'post_release_only']
        excluded_ids = {row['id'] for row in excluded}
        self.check(all(not excluded_ids.intersection(row['available_public_previews'])
                       for event in results.values() for row in event['as_of_readbacks']),
                   'post-release reports excluded from historical release decisions')
        pre, final = results['preliminary'], results['final']
        self.check((pre['reference_surprise_usd'], final['reference_surprise_usd']) == (None, '0.01'),
                   'hand check missing preliminary EPS and final 0.04 - 0.03')
        self.check(not pre['as_of_readbacks'][1]['original_05_calendar_scope'],
                   'November 18 preview lookup does not expand original evidence calendar')
        self.check((pre['prices']['daily_open_usd'], final['prices']['daily_open_usd']) == ('16.11', '14.90'),
                   'hand check both daily opens')
        self.check((pre['prices']['historical_open_gap_pct'], final['prices']['historical_open_gap_pct']) ==
                   ('-1.17', '-10.89'), 'hand check both retrospective session gaps')
        return dict(status='PASS_REPLAY_EXECUTION_EVIDENCE_INCOMPLETE', result=results,
                    post_release_only=excluded, checks_passed=len(self.checks), checks=self.checks,
                    public_capture_window={key: self.manifest[key] for key in
                                          ('captured_from_utc','captured_through_utc')},
                    acquisition_status={key: row['status'] for key, row in self.manifest['requests'].items()},
                    nyse_positive_control_records=len(control), market_orders_created=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--capture', default='captured')
    name = parser.parse_args().capture
    if Path(name).name != name or name in {'.', '..'}:
        parser.error('capture must be a directory name within wave6')
    print(json.dumps(Replay(HERE / name).run(), indent=2, ensure_ascii=False))


if __name__ == '__main__':
    main()
