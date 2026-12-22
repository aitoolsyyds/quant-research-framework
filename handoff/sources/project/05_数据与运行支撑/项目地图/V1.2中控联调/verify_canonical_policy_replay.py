"""Verify the supported Portal replay command against the native 03 ledger."""
from datetime import timedelta
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch


HERE = Path(__file__).resolve().parent
PORTAL = HERE.parents[1] / 'Investment_OS_2.0'
WORKER = HERE.parent / 'V1.2并行分派/portal'
sys.path[:0] = [str(PORTAL), str(WORKER / 'wave8')]
from domains.user_config import replay
import verify_wave8 as scenarios


class CanonicalReplay(scenarios.Replay):
    def call(self, *args, expected=0, db=None):
        command = [sys.executable, '-B', '-m', 'domains.user_config.replay',
                   '--policy-db', str(db or self.db), *args]
        process = subprocess.run(command, cwd=PORTAL, capture_output=True, text=True, timeout=12)
        self.commands.append({'command': command, 'exit_code': process.returncode, 'stderr': process.stderr})
        assert process.returncode == expected, (command, process.stdout, process.stderr)
        return json.loads(process.stdout)


def verify():
    manifest = json.loads(replay.CATALOG.read_bytes())
    catalog = {row['experiment_id'].rsplit(':', 1)[1]: row for row in manifest['packets'].values()}
    inputs = {str(path): scenarios.digest(path) for path in [replay.CATALOG, Path(replay.__file__),
              Path(replay.engine.__file__), replay.NATIVE / 'historical_risk.py',
              *(replay.PROJECT / row[key]['path'] for row in catalog.values()
                for key in ('packet', 'controller_history_receipt')), *scenarios.NATIVE_BOOKS.values()]}
    baseline = scenarios.originals(catalog, inputs)
    commands, findings, cases = [], [], {}
    with TemporaryDirectory(prefix='quant-v12-canonical-policy-') as temporary:
        state = Path(temporary) / 'state'
        cli = CanonicalReplay(state / 'policies.sqlite3', commands, catalog)
        with scenarios.app(state, commands) as port:
            value = scenarios.Scope(port, 'value')
            short = scenarios.Scope(port, 'short_term')
            scopes = {'value': value.publish(), 'short_term': short.publish()}
            for label, scope in [('Mom12m', 'value'), ('AssetGrowth', 'value'), ('AssetGrowth', 'short_term')]:
                started = cli.start(label, scope)
                assert not started['replayed']
                rerun = cli.start(label, scope)
                assert rerun == {**started, 'replayed': True}
                book = cli.read(started['admission']['run_id'])
                findings.append(scenarios.checked_book(book, label, scopes[scope], catalog[label], baseline[label]))
            before = scenarios.counts(cli.db)
            assert cli.start('Mom12m', 'short_term', expected=2)['reason'] == 'PACKET_POLICY_SCOPE_NOT_APPROVED'
            assert cli.start('AssetGrowth', 'combined', expected=2)['reason'] == 'PACKET_POLICY_SCOPE_NOT_APPROVED'
            wrong = Path(temporary) / 'untrusted' / 'policies.sqlite3'
            wrong.parent.mkdir()
            with sqlite3.connect(wrong) as other:
                other.execute('CREATE TABLE portal_records(kind, id, owner, body, digest)')
            unchanged = scenarios.digest(wrong)
            assert cli.start('AssetGrowth', 'value', db=wrong, expected=2)['reason'] == 'CANONICAL_POLICY_STORE_REQUIRED'
            assert scenarios.digest(wrong) == unchanged and scenarios.counts(cli.db) == before
            with patch.multiple(scenarios, prepare=replay.prepare, commit=replay.commit,
                                shared_store=replay.shared_store, Rejected=replay.Rejected, __file__=__file__):
                race, accepted_before_withdrawal = scenarios.check_races(cli, short, port)
                active = short.publish(expires_at=(replay.now() + timedelta(seconds=2)).isoformat())
                store = replay.shared_store(cli.db)
                plan = cli.prepare('AssetGrowth', 'short_term')
                before = scenarios.counts(cli.db)

                def wait_for_expiry():
                    from time import sleep
                    sleep(max(0, (scenarios.instant(active['expires_at']) - replay.now()).total_seconds()) + 0.03)

                expiry = scenarios.rejected('POLICY_NOT_AVAILABLE',
                           lambda: replay.commit(store, plan, before_final_check=wait_for_expiry), policy_status='expired')
                assert scenarios.counts(cli.db) == before
                cases.update(withdrawal_race=race, expiry=expiry, crash=scenarios.check_crash(cli, short, commands))
        with scenarios.app(state, commands) as port:
            short = scenarios.Scope(port, 'short_term')
            assert cli.read(accepted_before_withdrawal['admission']['run_id']) == accepted_before_withdrawal
            recovered = cli.start('AssetGrowth', 'short_term')
            assert not recovered['replayed'] and cli.start('AssetGrowth', 'short_term')['replayed']
            policy = short.publish(limit_action='pause_and_review')
            normal = cli.start('AssetGrowth', 'short_term')
            assert normal['admission']['policy_id'] == policy['config_id']
            assert cli.call('reviews')['items'] == []
            policy = short.publish(max_positions='0', limit_action='pause_and_review')
            before = scenarios.counts(cli.db)
            denied = cli.start('AssetGrowth', 'short_term', expected=2)
            assert denied['reason'] == 'MANUAL_REVIEW_REQUIRED'
            review = denied['review']
            assert review['policy_id'] == policy['config_id'] and not review['execution_permitted']
            assert review['evidence']['reason'] == 'TARGET_POSITION_LIMIT_EXCEEDED'
            assert cli.start('AssetGrowth', 'short_term', expected=2) == denied
            assert cli.call('reviews')['items'] == [review]
            assert scenarios.counts(cli.db) == {**before, 'replay_review_evidence': 1}
            short.publish(max_positions='0', limit_action='block_new')
            assert cli.start('AssetGrowth', 'short_term', expected=2)['reason'] == 'TARGET_POSITION_LIMIT_EXCEEDED'
            cases['review'] = review
            cases['allowed_with_untriggered_review_action'] = normal['admission']
        final = scenarios.counts(cli.db)
        assert final == {'portfolio_runs': 6, 'portfolio_events': 48, 'replay_admissions': 6,
                         'replay_review_evidence': 1}
        with sqlite3.connect(cli.db.as_uri() + '?mode=ro', uri=True) as db:
            assert db.execute('PRAGMA integrity_check').fetchall() == [('ok',)]
            assert db.execute('PRAGMA foreign_key_check').fetchall() == []
    assert all(scenarios.digest(Path(path)) == digest for path, digest in inputs.items())
    return {'status': 'PASS', 'verified_at': replay.now().isoformat(), 'accepted': findings, 'cases': cases,
            'final': final, 'source_sha256_unchanged': inputs, 'commands': commands}


if __name__ == '__main__':
    if sys.argv[1] == '--stage-and-kill':
        database, packet, digest, scope = sys.argv[2:]

        def staged():
            print('NATIVE_AND_ADMISSION_STAGED', flush=True)
            raise SystemExit(sys.stdin.read() or 1)

        store = replay.shared_store(database)
        replay.commit(store, replay.prepare(store, packet, digest, scope), before_final_check=staged)
    else:
        result = verify()
        with Path(sys.argv[1]).open('x') as output:
            json.dump(result, output, indent=2, ensure_ascii=False)
        print(json.dumps({'status': result['status'], 'numbers': result['final'],
                          'commands': len(result['commands'])}))
