"""Read the real bounded worker journal through the normal Portal process."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import sha256
import json
from pathlib import Path
import signal
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import urlencode, urlsplit
from urllib.request import Request, urlopen


HERE = Path(__file__).resolve().parent
MAP = HERE.parents[1]
PORTAL = MAP.parent / 'Investment_OS_2.0'
WORKER = MAP / 'V1.2并行分派/execution/wave12'
MANIFEST = WORKER.parent / 'wave9/source_manifest.json'
API = '/api/research-close-worker'


def json_response(port, query, expected=200, *, method='GET'):
    request = Request(f'http://127.0.0.1:{port}{query}', method=method)
    try:
        result = urlopen(request, timeout=6)
    except HTTPError as exc:
        result = exc
    with result:
        assert result.status == expected and result.headers['Cache-Control'] == 'no-store'
        return json.load(result) if method != 'HEAD' else result.read()


def now():
    return datetime.now(timezone.utc).isoformat(timespec='microseconds')


def digest(path):
    return sha256(path.read_bytes()).hexdigest()


def check():
    expected = json.loads((WORKER/'moderator_recheck/all_closed_from_real_worker.json').read_text())
    original = WORKER/'moderator_recheck/worker_state'
    seal = {name:digest(original/name) for name in ('worker.sqlite3','close.sqlite3')}
    state = WORKER/'canonical_state'
    commands = []
    with TemporaryDirectory(prefix='quant-canonical-close-worker-') as portal_state:
        @contextmanager
        def launch(db=None):
            args = [sys.executable,'-B',str(PORTAL/'serve.py'),'--port','0','--state-dir',portal_state,
                    '--research-close-source',str(MANIFEST)]
            if db is not None:
                args.extend(['--research-close-worker-db', str(db)])
            with subprocess.Popen(args,stdout=subprocess.PIPE,stderr=subprocess.PIPE,text=True) as process:
                try:
                    line = process.stdout.readline().strip()
                    assert line.startswith('Investment OS: http://127.0.0.1:') and line.endswith('/apps/web/'), line
                    yield urlsplit(line.removeprefix('Investment OS: ')).port
                finally:
                    process.terminate()
                    _, error = process.communicate(timeout=8)
                    commands.append({'argv':args,'returncode':process.returncode,'stderr':error})
            assert process.returncode == -int(signal.SIGTERM)

        def apply(limit, through='2021-12-03T21:17:00Z'):
            args=[sys.executable,'-B',str(WORKER/'worker.py'),'drain','--state',str(state),'--limit',str(limit),
                  '--through',through]
            process=subprocess.run(args,text=True,capture_output=True,timeout=15,check=True)
            commands.append({'argv':args,'returncode':process.returncode,'stderr':process.stderr})
            return json.loads(process.stdout)

        def at(value):
            return API+'?'+urlencode({'reported_at':value})

        with launch(original/'worker.sqlite3') as port:
            # Read the actual isolated SIGKILL/restart evidence via the normal server, not a mirror.
            stamps={item['key']:item['published_at_utc'] for item in expected['events']}
            first = stamps['ordinary-week']
            earlier=(datetime.fromisoformat(first)-timedelta(microseconds=1)).isoformat()
            assert json_response(port,at(earlier))['completed'] == 0
            assert json_response(port,at(first))['completed'] == 1
            assert json_response(port,at(expected['reported_at'])) == expected
            assert json_response(port,at(first),method='HEAD') == b''
            assert json_response(port,at(first),405,method='POST') == {'error':'READ_ONLY'}
            assert json_response(port,at('2021-11-26T18:00:00'),400)['error'] == 'INVALID_CLOSE_WORKER_QUERY'
            assert json_response(port,at(first)+'&reported_at=duplicate',400)['error'] == 'INVALID_CLOSE_WORKER_QUERY'
            assert json_response(port,'/api/research-close?period=week&strategy=combined&date=2021-06-07'
                                 '&reported_at=2026-12-07T16%3A07%3A28.595070Z')['metrics']['closing_nav'] == '2045.57'
        assert seal == {name:digest(original/name) for name in seal}
        first_run=apply(2)
        assert first_run['remaining_due'] == 3 and len(first_run['completed_now']) == 2
        with launch(state/'worker.sqlite3') as port:
            assert json_response(port,at(now()))['completed'] == 2
            finish=apply(3)
            assert finish['remaining_due'] == 0 and len(finish['completed_now']) == 3
            cutoff=now()
            result=json_response(port,at(cutoff))
            assert result['completed'] == result['observed_attempts'] == 5
            replay=apply(5)
            assert replay['attempted'] == 0 and replay['already_completed'] == first_run['completed_now']+finish['completed_now']
            assert json_response(port,at(cutoff)) == result
        with launch(state/'worker.sqlite3') as port:
            assert json_response(port,at(cutoff)) == result
        with launch() as port:
            assert json_response(port,at(cutoff),404) == {'error':'CLOSE_WORKER_NOT_CONFIGURED'}
    return {'status':'PASS','at':now(),'commands':commands,'worker_status':result,'isolated_recovery_read':expected,
            'database_pins_unchanged':seal,'restart_verified':True,'state':str(state)}


if __name__ == '__main__':
    payload=check()
    with (HERE/'continuous_close_api_receipt.json').open('x') as f:
        json.dump(payload,f,ensure_ascii=False,indent=2)
        f.write('\n')
    print(f"PASS original serve.py, {len(payload['commands'])} commands, {payload['worker_status']['completed']} real worker receipts")
