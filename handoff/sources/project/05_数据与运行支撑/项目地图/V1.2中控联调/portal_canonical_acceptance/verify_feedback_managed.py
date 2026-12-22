"""Verify both consumers through the managed state CLI and the same Portal readback."""
from contextlib import closing
from datetime import timedelta
from hashlib import sha256
import json
from pathlib import Path
from shutil import copyfile
import sqlite3
import subprocess
import sys
from urllib.parse import urlencode


HERE = Path(__file__).resolve().parent
MAP = HERE.parents[1]
PORTAL = MAP.parent / 'Investment_OS_2.0'
WORKER = MAP / 'V1.2并行分派/portal/wave9'
sys.path[:0] = [str(PORTAL), str(WORKER)]
from domains.historical_performance import admitted, admitted_routes, feedback
from verify_wave9 import app, Scope, get
from verify_admitted_history import html


ARCHIVE = HERE / 'admitted_history_readback_v2'


def pin(path):
    return sha256(path.read_bytes()).hexdigest()


def verify(output):
    output.mkdir()
    state = output / 'state'
    state.mkdir()
    files = ('policies.sqlite3', 'admitted_history.sqlite3')
    references = {name: pin(ARCHIVE / 'state' / name) for name in files}
    for name in files:
        copyfile(ARCHIVE / 'state' / name, state / name)
        assert pin(state / name) == references[name]
    commands, reports, receipts, rejected = [], {}, [], {}

    def run(module, *args, expected=0):
        cmd = [sys.executable, '-B', '-m', 'domains.' + module, *map(str, args)]
        tool = subprocess.run(cmd, cwd=PORTAL, capture_output=True, text=True, timeout=24)
        commands.append({'argv': cmd, 'exit': tool.returncode, 'stderr': tool.stderr})
        assert tool.returncode == expected, (cmd, tool.stdout, tool.stderr)
        return json.loads(tool.stdout)

    def dispatch(action, *args, expected=0):
        return run('historical_performance.feedback', '--state-dir', state, action, *args, expected=expected)

    def one_report(port, label, result):
        receipt = result['feedback']
        run_id = result['history']['run']['source_run_id']
        released = receipt['available_at']
        early = (admitted.instant(released) - timedelta(microseconds=1)).isoformat()
        at = ['--source-run-id', run_id, '--as-of', released]
        assert dispatch('inspect', '--source-run-id', run_id, '--as-of', early, expected=2)['reason'] == 'FEEDBACK_NOT_YET_AVAILABLE'
        direct = get(port, f'{admitted.API}/{run_id}', decision_at=released)[1]
        assert direct['feedback']['report_id'] == receipt['report_id'] and 'receipts' not in direct
        selected = dispatch('inspect', *at)
        scope = ['--strategy-id', selected['strategy_id'], '--report-id', selected['report_id'],
                 '--policy-id', selected['policy_id'], '--target-set-sha256', selected['target_set_sha256']]
        for consumer in ('01', '02'):
            for index, error in [(1,'FEEDBACK_STRATEGY_MISMATCH'), (3,'FEEDBACK_REPORT_VERSION_MISMATCH'),
                                 (5,'FEEDBACK_POLICY_VERSION_MISMATCH'), (7,'FEEDBACK_02_TARGET_VERSION_MISMATCH')]:
                wrong = list(scope)
                wrong[index] = 'unrelated'
                refusal = dispatch('receive', *at, '--consumer', consumer, *wrong, expected=2)
                assert refusal['reason'] == error
                rejected[f'{label}/{consumer}/{scope[index-1]}'] = error
            refusal = dispatch('receive', *at, '--consumer', consumer, *scope, '--card-id', 'unbound-card', expected=2)
            assert refusal['reason'] == 'NO_ORIGINATING_01_JUDGMENT'
            accepted = dispatch('receive', *at, '--consumer', consumer, *scope)
            assert accepted['consumer'] == consumer and accepted['source_run_id'] == run_id
            assert accepted['originating_judgment_card_id'] is None and len(accepted['original_target_versions']) == 3
            assert {accepted[field] for field in ('decision_effect','score_effect','target_effect')} == {'none'}
            assert dispatch('receive', *at, '--consumer', consumer, *scope) == accepted
            assert dispatch('read', '--receipt-id', accepted['receipt_id']) == accepted
            receipts.append(accepted)
        now_view = get(port, f'{admitted.API}/{run_id}')[1]
        assert {item['receipt_id'] for item in now_view['receipts']} == {item['receipt_id'] for item in receipts[-2:]}
        assert 'receipts' not in get(port, f'{admitted.API}/{run_id}', decision_at=released)[1]
        current_url = admitted_routes.PAGE + '?' + urlencode({'run_id':run_id})
        browser_page = html(port, current_url)
        assert all(value in browser_page for value in ('反馈接收', '01 投资研究', '02 量化选股', '独立策略观察', '原目标版本'))
        reports[label] = {'source_run_id':run_id, 'feedback_available_at':released, 'report_id':receipt['report_id'],
                          'closing_nav':result['history']['performance']['closing_nav'],
                          'receipt_ids':[item['receipt_id'] for item in receipts[-2:]]}

    with app(state, commands) as port:
        start_seals = {name:pin(state/name) for name in files}
        original = {name:json.loads((ARCHIVE/f'{name}_report.json').read_text()) for name in ('Mom12m','AssetGrowth')}
        for label, original_report in original.items():
            one_report(port, label, original_report)
        assert all(pin(state/name) == value for name,value in start_seals.items())
        policy = Scope(port,'value').publish(budget='1250.00')
        origin = original['Mom12m']['history']['run']['research_packet']
        catalog = json.loads(admitted.replay.CATALOG.read_bytes())
        packet = catalog['packets'][origin['packet_sha256']]['packet']
        live = run('user_config.replay','--policy-db',state/'policies.sqlite3','start','--packet',
                   admitted.PROJECT/packet['path'],'--packet-sha256',packet['sha256'],
                   '--policy-scope','value','--capital','1150.00')
        new_run = live['admission']['run_id']
        assert live['admission']['policy_id'] == policy['config_id']
        assert dispatch('inspect','--source-run-id',new_run,'--as-of',admitted.replay.now().isoformat(),expected=2)['reason'] == 'ADMITTED_HISTORY_UNKNOWN'
        published = run('historical_performance.admitted','--state-dir',state,'publish','--source-run-id',new_run,
                        '--event-upper-seq',7,'--experiment-id',origin['historical_experiment_id'],'--policy-scope','value')
        one_report(port,'new_Mom12m_policy',published)
        assert reports['new_Mom12m_policy']['closing_nav'] == '885.10'
        assert reports['new_Mom12m_policy']['report_id'] != reports['Mom12m']['report_id']
    with app(state, commands) as port:
        for info in reports.values():
            again = get(port, f"{admitted.API}/{info['source_run_id']}")[1]
            assert {item['receipt_id'] for item in again['receipts']} == set(info['receipt_ids'])
    store = feedback.receipt_path(state)
    with closing(sqlite3.connect(store.as_uri() + '?mode=ro',uri=True)) as db:
        assert db.execute('PRAGMA integrity_check').fetchall() == [('ok',)]
        assert dict(db.execute('SELECT owner, COUNT(*) FROM portal_records GROUP BY owner')) == {'01':3,'02':3}
    assert all(pin(ARCHIVE/'state'/name) == value for name,value in references.items())
    return {'status':'PASS','at':admitted.replay.now().isoformat(),'command_count':len(commands),'commands':commands,
            'reports':reports,'receipts':receipts,'binding_denials':rejected,'state':str(state),
            'archive_unchanged':True,'restart_verified':True,'six_unique_receipts':len({x['receipt_id'] for x in receipts})==6}


if __name__ == '__main__':
    destination = Path(sys.argv[1]).resolve()
    assert destination.is_relative_to(HERE)
    result = verify(destination)
    (destination/'verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps({key:result[key] for key in ('status','command_count','reports','six_unique_receipts')}))
