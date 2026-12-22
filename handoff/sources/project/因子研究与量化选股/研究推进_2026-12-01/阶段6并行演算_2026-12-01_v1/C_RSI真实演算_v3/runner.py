"""One authorized three-native REAL RSI run; append+flush actual stdout and PID."""
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter
import argparse
import hashlib
import json
import os
import re
import sys
import traceback

sys.dont_write_bytecode = True
D = Path(__file__).resolve().parent


def save(path, obj):
    Path(path).write_text(json.dumps(obj, ensure_ascii=False, indent=2, allow_nan=False) + '\n')


def binding(path):
    path = Path(path).resolve()
    body = path.read_bytes()
    return {'path': str(path), 'bytes': len(body), 'sha256': hashlib.sha256(body).hexdigest()}


class Tee:
    def __init__(self, original, log):
        self.original, self.log = original, log

    def write(self, text):
        self.original.write(text)
        self.original.flush()
        self.log.write(text)
        self.log.flush()
        return len(text)

    def flush(self):
        self.original.flush()
        self.log.flush()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--input-receipt', type=Path, required=True)
    parser.add_argument('--entry-receipt', type=Path, required=True)
    parser.add_argument('--run-authorization', type=Path, required=True)
    parser.add_argument('--run-id', default='rsi_three_native_202012_fixedseed_v3')
    parser.add_argument('--print-plan', action='store_true')
    args = parser.parse_args()
    if not re.fullmatch(r'[A-Za-z0-9_]{1,96}', args.run_id):
        raise ValueError('canonical run ID required')
    log = (D / 'run.log').open('a', buffering=1)
    sys.stdout, sys.stderr = Tee(sys.stdout, log), Tee(sys.stderr, log)
    policy = json.loads((D / 'policy.json').read_text())
    command = [sys.executable, '-u', '-B', str(Path(__file__).resolve()),
               '--input-receipt', str(args.input_receipt.resolve()),
               '--entry-receipt', str(args.entry_receipt.resolve()),
               '--run-authorization', str(args.run_authorization.resolve()), '--run-id', args.run_id]
    def emit(obj):
        print(json.dumps(obj, ensure_ascii=False, allow_nan=False), flush=True)
    emit({'stage': 'PRELAUNCH_PLAN' if args.print_plan else 'PROCESS_START',
          'at_utc': datetime.now(timezone.utc).isoformat(), 'pid': os.getpid(), 'argv': command,
          'source': policy['source_id'], 'source_version': policy['source_version'],
          'definition_version': policy['project_version'], 'log': str(D / 'run.log'),
          'real_input_opened': False})
    if args.print_plan:
        save(D / 'launch_plan.json', {'status': 'READY_FOR_CONTROLLER_ENTRY_AND_RUN_BINDINGS',
             'actual_argv': command, 'log': str(D / 'run.log'), 'output': str(D / 'runs' / args.run_id),
             'terminal_note': 'Use actual native PTY/log; UI attachment not certified by this file.',
             'source': binding(D / 'runner.py'), 'policy': binding(D / 'policy.json')})
        return
    run = D / 'runs' / args.run_id
    run.mkdir(parents=True, exist_ok=False)
    state = {'status': 'STARTED_AUTHORIZATION_PENDING', 'pid': os.getpid(),
             'started_at_utc': datetime.now(timezone.utc).isoformat(), 'argv': command, 'origin': 'REAL'}
    save(run / 'state.json', state)
    try:
        # Verify root-declared code dependencies before importing calculation code.
        authority = json.loads(args.run_authorization.read_text())
        extra = authority.get('dependency_bindings', [])
        if isinstance(extra, dict):
            extra = list(extra.values())
        for ref in extra:
            if binding(ref['path']) != {k: ref[k] for k in ['path', 'bytes', 'sha256']}:
                raise ValueError('ROOT_EXTRA_DEPENDENCY_BINDING_CHANGED:' + str(ref['path']))
        import real_entry
        ir = binding(args.input_receipt)
        accepted = real_entry.metadata(ir, policy['controller_dir'])
        refs = {'input_receipt': ir, 'input_manifest': accepted['input_manifest'],
                'entry_receipt': binding(args.entry_receipt), 'run_authorization': binding(args.run_authorization)}
        prepared = real_entry.prepare_real(**refs)
        emit({'stage': 'ROOT_GATES_PASSED_BEFORE_REAL_PACKET_READ', 'pid': os.getpid(),
              'input_manifest': refs['input_manifest'], 'grid_rows': sum(prepared['manifest']['rows_by_security'].values()),
              'source_rows_by_security': prepared['manifest'].get('source_rows_by_security'),
              'missing_policy': policy['missing_policy']})
        verification = []
        def checked(report):
            verification.append(report)
            emit({'stage': 'PINNED_C_ORACLE_COMPARISON', **report})
        outputs = real_entry.calculate_real(on_verification=checked, on_progress=emit, **refs)
        if len(outputs) != 3 or sum(o['value_status'] == 'VALID' for o in outputs) != len(verification):
            raise ValueError('output/oracle coverage differs')
        for row in outputs:
            emit({'stage': 'REAL_RAW_OUTPUT', **row})
        save(run / 'raw_outputs.json', outputs)
        save(run / 'numeric_verification.json', {'status': 'PASS_FOR_COMPLETE_FINITE_PREFIXES_ONLY',
             'checked': verification, 'invalid_prefixes_retained': [o['security_id'] for o in outputs if o['value_status'] != 'VALID'],
             'no_tol_change': True, 'no_gap_reset': True, 'effect_validation': False})
        summary = {'status': 'COMPLETE_SCOPED_RSI_NUMERIC_RUN_NOT_FACTOR_EFFICACY',
                   'origin': 'REAL', 'output_rows': 3, 'statuses': dict(Counter(o['value_status'] for o in outputs)),
                   'C_numeric_prefixes': len(verification), 'stage7_or8': 'LOCKED',
                   'input_refs': refs, 'component': binding(D / 'real_entry.py'),
                   'policy': binding(D / 'policy.json'), 'recorder': 'NATIVE_LOCAL_JSON_AND_APPEND_STDOUT',
                   'Qlib_workflow': 'NOT_REQUIRED_FOR_ONE_PURE_NUMERIC_ROUTE_NO_MODEL_OR_LABEL'}
        save(run / 'summary.json', summary)
        state.update(status='COMPLETE', ended_at_utc=datetime.now(timezone.utc).isoformat(), exit=0)
        save(run / 'state.json', state)
        save(run / 'manifest.json', {'status': summary['status'],
             'files': [binding(p) for p in sorted(run.iterdir()) if p.is_file()]})
        emit({'stage': 'RUN_COMPLETE', 'pid': os.getpid(), 'output': str(run), 'statuses': summary['statuses']})
    except BaseException as exc:
        state.update(status='FAILED_RETAINED', ended_at_utc=datetime.now(timezone.utc).isoformat(),
                     exit=1, error=repr(exc), traceback=traceback.format_exc())
        save(run / 'state.json', state)
        traceback.print_exc()
        raise


if __name__ == '__main__':
    main()
