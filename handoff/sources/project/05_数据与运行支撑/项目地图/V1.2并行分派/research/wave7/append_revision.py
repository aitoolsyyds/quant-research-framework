"""Append the reviewed Macy's EPS comparison to an isolated native Portal store."""
import argparse
from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
RESEARCH = HERE.parent
PROJECT = HERE.parents[4]
PORTAL = PROJECT / '05_数据与运行支撑/Investment_OS_2.0'
WAVE6 = RESEARCH / 'wave6'
RECEIPT_SHA = '83a0141c9bccca2a617525e54ca8495d464e7770b581ae3e1de224e5746ebb53'
KEY = 'macys-short_term'
PRIOR_ID = 'edb95f444d4d8fc48005301f2e1fcc54c2e5c8a3b1415046d3f513b3612bb82d'
PREVIEW_DOC = 'Benzinga 公告前的季度 EPS 预期'
PRICE_DOC = 'Yahoo Finance 事后日线开盘观察'

sys.path.insert(0, str(PORTAL))
from domains.opportunities import store


def checked_sources(prior):
    receipt = store.read(WAVE6 / 'RESULT.json', RECEIPT_SHA)
    artifacts = {item['path']: item['sha256'] for item in receipt['artifacts']}
    replay_path = WAVE6 / 'replay.json'
    replay_key = str(replay_path.relative_to(PROJECT))
    replay = store.read(replay_path, artifacts[replay_key])
    catalog = WAVE6 / 'public_sources.json'
    sources = store.read(catalog, artifacts[str(catalog.relative_to(PROJECT))])
    evidence = replay['result']['final']
    original, = (row['data'] for row in prior['evidence'] if row['id'] == evidence['release_id'])
    preview, prices = evidence['preview'], evidence['prices']
    store.require(replay['status'] == 'PASS_REPLAY_EXECUTION_EVIDENCE_INCOMPLETE'
                  and evidence['instrument_id'] == original['instrument_id'] == sources['instrument_id']
                  and evidence['period_end'] == original['payload']['period_end'] == sources['period_end']
                  and preview in sources['estimates'] and preview['use'] == 'public_preview'
                  and preview['intended_event'] == 'final', 'REPLAY_SOURCE_BINDING_MISMATCH')
    public_by = store.iso(preview['public_by_conservative_utc'])
    issuer_minute = store.iso(original['published_at'])
    issuer_available = store.iso(original['available_at'])
    store.require(public_by < issuer_minute == store.iso(evidence['issuer_publication_minute_utc'])
                  and issuer_available == store.iso(evidence['issuer_research_available_at_utc'])
                  and issuer_available == store.iso(prior['card']['decision_at']), 'REPLAY_CLOCK_MISMATCH')
    actual = original['payload']['adjusted_diluted_eps_usd']
    delta = str(Decimal(actual) - Decimal(preview['eps_usd']))
    store.require((actual, preview['eps_usd'], delta) == ('0.04', '0.03', '0.01')
                  and actual == evidence['actual_adjusted_diluted_eps_usd']
                  and delta == evidence['reference_surprise_usd']
                  and evidence['execution_eligible'] is False
                  and prices['classification'] == 'retrospective_session_open_reference_only'
                  and prices['executable_quote_usd'] is None and prices['price_cap_usd'] is None,
                  'REPLAY_EPS_OR_PRICE_BOUNDARY_MISMATCH')
    return {
        'schema': 'macys_short_term_public_comparison/1',
        'supersedes': PRIOR_ID,
        'input_snapshot_sha256': prior['card']['snapshot_sha256'],
        'replay_path': replay_key, 'replay_sha256': artifacts[replay_key],
        'public_sources_sha256': artifacts[str(catalog.relative_to(PROJECT))],
        'instrument_id': original['instrument_id'], 'period_end': evidence['period_end'],
        'release_id': evidence['release_id'], 'issuer_source': evidence['issuer_source'],
        'issuer_publication_minute_utc': evidence['issuer_publication_minute_utc'],
        'issuer_research_available_at_utc': evidence['issuer_research_available_at_utc'],
        'historical_eligibility_scope': 'inherited_original_case_window_only',
        'comparison_scope': 'public_benzinga_preview_only',
        'preview': preview, 'issuer_adjusted_diluted_eps_usd': actual,
        'difference_usd': delta,
        'excluded_post_release_estimates': replay['post_release_only'],
        'historical_price_reference': {**prices, 'source_url': sources['price_references']['plain_history_display']},
        'execution_eligible': False,
    }, replay['public_capture_window']['captured_through_utc']


def make_revision(prior, comparison, decision_at, captured_at):
    preview = comparison['preview']
    price = comparison['historical_price_reference']

    def evidence(evidence_id, document, url, note, payload):
        return {'id': evidence_id, 'data': {
            'document_id': document, 'revision': 1, 'instrument_id': comparison['instrument_id'],
            'published_at': None, 'available_at': decision_at, 'effective_at': decision_at,
            'ingested_at': decision_at, 'source': {'url': url, 'clock_basis': note}, 'payload': payload,
        }}

    additions = [
        evidence('M-Q3-2024-BENZINGA-PREVIEW', PREVIEW_DOC, preview['url'],
                 '历史预告按较晚的显示时间取纽约 06:22 可读，早于发行人 06:55 公告。当前补录，预告修订历史未取得。',
                 {'public_by_conservative_utc': preview['public_by_conservative_utc'],
                  'publisher': preview['publisher'], 'quarterly_eps_usd': preview['eps_usd'],
                  'comparison_reference_url': preview['comparison_reference_url'],
                  'clock_reference_url': preview['clock_reference_url']}),
        evidence('M-2024-12-11-OPEN-REFERENCE', PRICE_DOC, price['source_url'],
                 '14.90 美元为事后日线开盘字段，09:30 是时段标签。实际竞价成交时点、量和可执行双边报价未取得。',
                 {'daily_open_usd': price['daily_open_usd'], 'bar_label_utc': price['daily_bar_label_utc'],
                  'classification': price['classification'], 'executable_quote_usd': None}),
    ]
    record_evidence = prior['evidence'] + additions
    snapshot = {'publisher': '05', 'purpose': prior['card']['purpose'], 'as_of': decision_at,
                'usage': prior['card']['time_mode'], 'instrument_id': comparison['instrument_id'],
                'comparison': comparison, 'evidence': record_evidence, 'execution_eligible': False}
    snapshot_hash = store.digest(snapshot)
    card = {**prior['card'], 'decision_at': decision_at, 'snapshot_sha256': snapshot_hash,
            'reason_codes': ['NO_POINT_IN_TIME_EXECUTABLE_QUOTE'],
            'supporting_evidence': [
                'issuer_final_results',
                '相对 Benzinga 公告前发表的 0.03 美元季度预期，发行人公布的调整后摊薄 EPS 为 0.04 美元，差额 +0.01 美元。',
                '对比限于该公开预告。完整市场共识和当时可执行报价仍缺证据。',
            ],
            'evidence_ids': {row['data']['document_id']: row['id'] for row in record_evidence},
            'historical_evidence_as_of': prior['card']['decision_at'],
            'eps_comparison': comparison, 'executable_quote_usd': None,
            'execution_eligible': False, 'buy_price_cap': None, 'case_buy_price_cap': None}
    del card['card_id']
    card['card_id'] = store.digest(card)
    change = {'action': 'revise', 'supersedes': PRIOR_ID, 'replacement': card['card_id'],
              'effective_at': decision_at}
    record = {**prior, 'card': card, 'change': change, 'evidence': record_evidence,
              'source_artifact': comparison['replay_path'], 'snapshot_artifact': None,
              'source_capture_at': store.iso(captured_at.replace('+00:00', 'Z')),
              'source_capture_kind': 'actual_public_replay_capture',
              'revision_source_sha256': store.digest(comparison)}
    return record, {**snapshot, 'snapshot_sha256': snapshot_hash}


def append(path):
    path = path.resolve()
    store.require(path.is_relative_to(HERE) and path.is_file(), 'APPEND_REQUIRES_ISOLATED_WAVE7_STORE')
    prior, = (item for item in store.intake_real() if item['card']['card_id'] == PRIOR_ID)
    comparison, captured_at = checked_sources(prior)
    with closing(store.connect(path, 'rw')) as db, db:
        db.execute('BEGIN IMMEDIATE')
        latest = db.execute('''SELECT * FROM opportunity_version WHERE scope=? AND key=?
                             ORDER BY decision_time DESC LIMIT 1''', ('historical', KEY)).fetchone()
        store.require(latest is not None, 'APPEND_REQUIRES_VERIFIED_PRIOR')
        active = store.verified_row(latest)
        imported = active.pop('portal_imported_at')
        if active.get('revision_source_sha256') == store.digest(comparison):
            record, snapshot = make_revision(prior, comparison, active['card']['decision_at'], captured_at)
            store.require(record == active, 'EXISTING_REVISION_MISMATCH')
            inserted = 0
        else:
            store.require(active == prior, 'LATEST_REVISION_DIFFERS_FROM_VERIFIED_PRIOR')
            decision_at = store.now()
            store.require(imported < decision_at and decision_at > store.iso(prior['card']['decision_at']),
                          'CLOCK_PRECEDES_PRIOR_REGISTRATION')
            record, snapshot = make_revision(prior, comparison, decision_at, captured_at)
            imported = store.now()
            store.require(imported >= decision_at, 'IMPORT_CLOCK_PRECEDES_DECISION')
            db.execute('INSERT INTO opportunity_version VALUES(?,?,?,?,?,?,?)', (
                record['card']['card_id'], record['scope'], record['key'], decision_at,
                imported, store.digest(record), json.dumps(record, ensure_ascii=False, sort_keys=True)))
            inserted = 1
        count = db.execute('SELECT COUNT(*) FROM opportunity_version').fetchone()[0]
    return {'inserted': inserted, 'total_versions': count, 'portal_imported_at': imported,
            'transaction_finished_at': store.now(), 'record': record, 'snapshot': snapshot}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('state_dir', type=Path)
    args = parser.parse_args()
    path = (args.state_dir / 'opportunities.sqlite3').resolve()
    if not path.is_relative_to(HERE) or not path.is_file():
        parser.error('Use an initialized, existing state directory inside wave7')
    print(json.dumps(append(path), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
