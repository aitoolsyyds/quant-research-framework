"""Publish original 03 admissions through the managed Portal state and verify 04's read surface."""
from contextlib import closing
from datetime import timedelta
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent
MAP = HERE.parents[1]
PORTAL = MAP.parent / 'Investment_OS_2.0'
WORKER = MAP / 'V1.2并行分派/portal/wave9'
sys.path[:0] = [str(PORTAL), str(WORKER)]
from domains.historical_performance import admitted, admitted_routes
from verify_wave9 import app, canonical_windows, check_published, counts, digest, feedback_boundaries, get, Scope


def html(port, route, params=None):
    address = f'http://127.0.0.1:{port}{route}' + ('?' + urlencode(params) if params else '')
    with urlopen(address, timeout=6) as response:
        assert response.headers['Cache-Control'] == 'no-store'
        return response.read().decode()


def verify(out):
    out.mkdir()
    state = out / 'state'
    policy_path = state / 'policies.sqlite3'
    history_file = state / 'admitted_history.sqlite3'
    commands = []
    manifest = json.loads(admitted.replay.CATALOG.read_text())
    packets = {row['experiment_id'].rsplit(':', 1)[-1]: row for row in manifest['packets'].values()}
    run_summaries, published, denials = {}, {}, {}

    def command(launcher, *args, expected=0):
        cmd = [sys.executable, '-B', '-m', launcher, *map(str, args)]
        runner = subprocess.run(cmd, cwd=PORTAL, capture_output=True, text=True, timeout=22)
        assert runner.returncode == expected, (cmd, runner.stderr, runner.stdout)
        commands.append({'argv': cmd, 'exit': runner.returncode, 'stderr': runner.stderr})
        return json.loads(runner.stdout)

    def execute(purpose, *args, expected=0):
        return command('domains.user_config.replay', '--policy-db', policy_path, purpose, *args, expected=expected)

    def publish(run_id, experiment, scope, upper=7, where=state, expected=0):
        return command('domains.historical_performance.admitted', '--state-dir', where, 'publish',
                       '--source-run-id', run_id, '--event-upper-seq', upper, '--experiment-id', experiment,
                       '--policy-scope', scope, expected=expected)

    cutoff = admitted.timestamp(admitted.replay.now().isoformat())
    with app(state, commands) as port:
        original = canonical_windows(port, cutoff)
        assert '已准入模拟账本' in html(port, '/apps/web/research-history')
        assert '尚无已准入并发布' in html(port, admitted_routes.PAGE)
        for label, scope in [('Mom12m', 'value'), ('AssetGrowth', 'short_term')]:
            cfg = Scope(port, scope)
            policy = cfg.publish()
            packet = packets[label]
            experiment = packet['experiment_id']
            args = ['--packet', admitted.PROJECT / packet['packet']['path'], '--packet-sha256', packet['packet']['sha256'],
                    '--policy-scope', scope]
            opening = execute('start', *args)
            run_id = opening['admission']['run_id']
            assert get(port, f'{admitted.API}/{run_id}') == (404, {'error': 'ADMITTED_HISTORY_UNKNOWN'})
            original_book = execute('read', '--run-id', run_id)['book']
            assert publish(run_id, experiment, scope, upper=6, expected=2)['reason'] == 'ADMISSION_EVENT_UPPER_SEQ_MISMATCH'
            reject_scope = 'short_term' if scope == 'value' else 'value'
            assert publish(run_id, experiment, reject_scope, expected=2)['reason'] == 'ADMISSION_POLICY_SCOPE_MISMATCH'
            assert publish(run_id, 'unknown-id', scope, expected=2)['reason'] == 'HISTORICAL_EXPERIMENT_MISMATCH'
            if label == 'AssetGrowth':
                cfg.withdraw(policy)
                fixture = admitted.load_source(policy_path, run_id, 7, experiment, scope)
                registered = admitted.AdmittedHistory(history_file).register(fixture)
                actual = get(port, f'{admitted.API}/{run_id}')[1]
                assert actual['status'] == 'not_yet_available' and actual['registered_at'] == registered['registered_at']
            before = digest(policy_path)
            result = publish(run_id, experiment, scope)
            assert digest(policy_path) == before and publish(run_id, experiment, scope) == result
            if label == 'Mom12m':
                cfg.withdraw(policy)
            rejected = execute('start', *args, expected=2)
            assert rejected['reason'] == 'POLICY_NOT_AVAILABLE' and rejected['evidence']['policy_status'] == 'withdrawn'
            archive = json.loads((admitted.PROJECT / packet['controller_history_receipt']['path']).read_text())['history']
            summary = check_published(opening, original_book, policy, archive, result)
            run_summaries[label] = summary
            published[label] = feedback_boundaries(port, summary)
            released = summary['feedback_available_at']
            just_before = (admitted.instant(released) - timedelta(microseconds=1)).isoformat()
            detail = html(port, admitted_routes.PAGE, {'run_id': run_id, 'decision_at': released})
            assert all(field in detail for field in (summary['report_id'], summary['source_ledger_id'], summary['closing_nav'],
                                                      '03 准入', 'Portal 登记', '首次可用时间', '缺可比序列'))
            earlier = html(port, admitted_routes.PAGE, {'run_id': run_id, 'decision_at': just_before})
            assert '尚无可用报告' in earlier and summary['report_id'] not in earlier
            assert f'name="run_id" value="{run_id}"' in earlier
            assert summary['policy_id'] not in earlier
            (out / f'{label}_report.json').write_text(json.dumps(result, ensure_ascii=False, indent=2))
            (out / f'{label}_page.html').write_text(detail)
            try:
                urlopen(Request(f'http://127.0.0.1:{port}{admitted.API}/{run_id}', data=b'{}'), timeout=6)
            except HTTPError as exc:
                assert exc.code == 405 and exc.headers['Allow'] == 'GET, HEAD'
            else:
                raise AssertionError('Read-only route accepted POST')

        assert counts(history_file) == {'config': 2, 'publication': 2, 'report': 2, 'run': 2}
        assert canonical_windows(port, cutoff) == original
        assert 'Mom12m' in html(port, admitted_routes.PAGE) and 'AssetGrowth' in html(port, admitted_routes.PAGE)
        assert '尚无已准入并发布' in html(port, admitted_routes.PAGE, {'decision_at': cutoff})
        assert get(port, f'{admitted.API}/invalid')[0] == 400
        assert get(port, f'{admitted.API}/{run_id}', decision_at='2021-08-02T13:30:00')[0] == 400

    altered = out / 'altered-state'
    altered.mkdir()
    changed_db = altered / policy_path.name
    copyfile(policy_path, changed_db)
    with closing(sqlite3.connect(changed_db)) as db, db:
        event_json, = db.execute('SELECT snapshot FROM portfolio_events WHERE run_id=? AND seq=7', (run_id,)).fetchone()
        event = json.loads(event_json)
        event.pop('ledger_id')
        event['nav_exact'] = '999.99'
        event['ledger_id'] = admitted.replay.engine.hash_body(event)
        db.execute('UPDATE portfolio_events SET snapshot=? WHERE run_id=? AND seq=7',
                   (admitted.replay.engine.encoded(event), run_id))
    denial = publish(run_id, experiment, scope, where=altered, expected=2)
    assert denial['reason'] == 'ADMITTED_EVENTS_DIFFER_FROM_SOURCE' and not (altered / history_file.name).exists()
    denials['rehash_with_changed_nav'] = denial

    with app(state, commands) as port:
        for label, summary in run_summaries.items():
            assert feedback_boundaries(port, summary) == published[label]
        assert canonical_windows(port, cutoff) == original
        assert len(counts(history_file)) == 4
    with closing(sqlite3.connect(history_file.as_uri() + '?mode=ro', uri=True)) as db:
        assert db.execute('PRAGMA integrity_check').fetchall() == [('ok',)]
    return {'status':'PASS', 'at':admitted.replay.now().isoformat(), 'state_dir':str(state), 'runs':run_summaries,
            'feedback_boundaries':published, 'denials':denials, 'command_count':len(commands), 'commands':commands,
            'older_windows_identical': True, 'read_only_http': True, 'restart_readback': True, 'rows':counts(history_file)}


if __name__ == '__main__':
    output = Path(sys.argv[1]).resolve()
    assert output.is_relative_to(HERE)
    result = verify(output)
    (output / 'verification.json').write_text(json.dumps(result, ensure_ascii=False, indent=2) + '\n')
    print(json.dumps({key: result[key] for key in ('status','runs','command_count','rows')}, ensure_ascii=False))
