"""Copy unchanged Beta expansion controls and inspect native contracts/state, without launching jobs."""
from pathlib import Path
from hashlib import sha256
import datetime
import json
import shutil
import sqlite3
import sys

HERE = Path(__file__).resolve().parent
BASE = HERE.parents[1]
PIPE = BASE / '本地自动流水线_2026-12-03'
DEPLOY = PIPE / 'beta_representative_run_v1'
sys.path.insert(0, str(PIPE / 'scheduler_v2'))
from contracts import load_plan


def require(value, message):
    if not value:
        raise ValueError(message)


def pin(path):
    raw = path.read_bytes()
    return dict(path=str(path), bytes=len(raw), sha256=sha256(raw).hexdigest())


def read_pin(ref):
    path = Path(ref['path'])
    require(path.resolve() == path and pin(path) == ref, 'CONTROL_PIN_DRIFT:' + str(path))
    return json.loads(path.read_bytes())


def save(name, value):
    path = HERE / name
    with path.open('x') as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write('\n')
    return pin(path)


def main():
    deployment = json.loads((DEPLOY / 'DEPLOYMENT.json').read_bytes())
    config_source = Path(deployment['expansion_plan']['path'])
    policy_source = Path(deployment['policy']['path'])
    config = read_pin(deployment['expansion_plan'])
    policy = read_pin(deployment['policy'])
    activation = read_pin(deployment['activation'])
    scope = read_pin(activation['scope'])
    require(config_source == DEPLOY / 'expansion_126_plan.json' and
            policy_source == DEPLOY / 'policy.json', 'EXACT_EXISTING_EXPANSION')
    require(activation['real_enabled'] is True and activation['efficacy_authorized'] is False and
            len(config['tasks']) == len(activation['tasks']) == 126, 'EXACT_126_EXISTING_ACTIVATION')
    require(policy['state_dir'] == activation['state_dir'] == str(DEPLOY / 'state'), 'EXISTING_STATE_ONLY')
    require(policy['output_roots'] == [str(DEPLOY / 'outputs')], 'EXISTING_OUTPUT_ROOT_ONLY')
    for source, name in [(config_source, 'config.json'), (policy_source, 'policy.json')]:
        target = HERE / name
        require(not target.exists(), 'NO_PREPARATION_OVERRIDE')
        shutil.copyfile(source, target)
        require(source.read_bytes() == target.read_bytes(), 'BYTE_IDENTICAL_CONTROL_COPY')
    state, resources, nodes, versions = load_plan(HERE / 'config.json', HERE / 'policy.json')
    old_state, old_resources, old_nodes, old_versions = load_plan(
        PIPE / 'beta_market_202102_wave_v1/config.json', policy_source)
    require(state == old_state == DEPLOY / 'state' and resources == old_resources,
            'STATE_OR_RESOURCE_DRIFT')
    require(len(nodes) == 126 and len(old_nodes) == 4 and
            all(nodes[name] == value for name, value in old_nodes.items()), 'EXISTING_FOUR_IDENTITIES_DRIFT')
    database = state / 'pipeline.sqlite3'
    connection = sqlite3.connect('file:' + str(database) + '?mode=ro', uri=True)
    try:
        connection.execute('PRAGMA query_only=ON')
        rows = connection.execute('SELECT id,identity,state,phase,outputs,receipt,result_identity FROM tasks ORDER BY id').fetchall()
    finally:
        connection.close()
    require({row[0] for row in rows} == set(old_nodes), 'UNEXPECTED_EXISTING_SQLITE_TASKS')
    existing = []
    for task_id, identity, status, phase, outputs, receipt, result_identity in rows:
        require(identity == nodes[task_id]['identity'] and status == 'passed' and phase == 'check',
                'EXISTING_TASK_NOT_ACCEPTED:' + task_id)
        require(json.loads(outputs) == nodes[task_id]['task']['outputs'], 'EXISTING_OUTPUT_IDENTITY')
        existing.append(dict(task=task_id, identity=identity, state=status, phase=phase,
                             receipt=receipt, result_identity=result_identity))
    pending = []
    for task_id, node in nodes.items():
        if task_id in old_nodes:
            continue
        outputs = [Path(path) for path in node['task']['outputs']]
        require(all(not path.exists() for path in outputs), 'UNADOPTED_PENDING_OUTPUT:' + task_id)
        require(all(str(path) == activation['tasks'][task_id]['output'] for path in outputs), 'ACTIVATION_OUTPUT_MISMATCH')
        pending.append(dict(task=task_id, identity=node['identity'], outputs=[str(path) for path in outputs],
                            dependencies=node['task']['dependencies']))
    require(len(pending) == 122, 'EXACT_122_PENDING')
    controls = {}
    for task in config['tasks']:
        for ref in task['inputs']:
            previous = controls.setdefault(ref['path'], ref)
            require(previous == ref, 'CONFLICTING_INPUT_CONTROL_PIN')
    for ref in controls.values():
        read_pin(ref)
    code = {}
    for ref in activation['code'] + [p for e in policy['entries'] for p in e['pins']]:
        old = code.setdefault(ref['path'], ref)
        require(old == ref, 'CONFLICTING_CODE_PIN')
    for ref in code.values():
        require(pin(Path(ref['path'])) == ref, 'CODE_PIN_DRIFT:' + ref['path'])
    prepared = {}
    references = [row['values'] for row in scope['old_tail']]
    references += list(scope['older_monthly'].values()) + list(scope['new_monthly'].values())
    references += [part['ref'] for market in scope['market_inputs'].values() for part in market['parts']]
    for ref in references:
        previous = prepared.setdefault(ref['path'], ref)
        require(previous == ref, 'CONFLICTING_PREPARED_METADATA')
    observed = []
    for ref in prepared.values():
        path = Path(ref['path'])
        stat = path.stat()
        require(path.resolve() == path and path.is_file() and stat.st_size == ref['bytes'], 'PREPARED_SIZE_OR_PATH_DRIFT:' + str(path))
        require('mtime_ns' not in ref or stat.st_mtime_ns == ref['mtime_ns'], 'PREPARED_MTIME_DRIFT:' + str(path))
        observed.append(dict(ref=ref, stat=dict(dev=stat.st_dev, ino=stat.st_ino, size=stat.st_size,
                                               mtime_ns=stat.st_mtime_ns, ctime_ns=stat.st_ctime_ns)))
    require(resources['production_slots'] == resources['comparison_slots'] == 1 and
            resources['memory_budget_bytes'] == 2 * 2**30 and resources['min_free_disk_bytes'] == 8 * 2**30,
            'ORIGINAL_SLOT_AND_BUDGET')
    require(all(r['rss_bytes'] == 2**30 and r['threads'] == 2 and r['output_bytes'] == 64 * 2**20
                for r in resources['classes'].values()), 'ORIGINAL_RESOURCE_CLASSES')
    observed_ref = save('PREPARED_METADATA.json', dict(files=observed, unique_files=len(observed),
        unique_bytes=sum(row['stat']['size'] for row in observed), numeric_body_opens=0,
        note='stat metadata only; payload hashes remain mandatory at original worker consumption'))
    source_refs = [pin(path) for path in [config_source, policy_source, DEPLOY/'DEPLOYMENT.json',
        DEPLOY/'activation.json', PIPE/'beta_market_202102_wave_v1/config.json',
        PIPE/'beta_market_202102_wave_v1/plan.json', PIPE/'scheduler_v2/contracts.py',
        PIPE/'scheduler_v2/pipeline.py', PIPE/'scheduler_v2/processes.py', PIPE/'scheduler_v2/state.py']]
    result = dict(status='BETA126_UNCHANGED_CONTROLS_AND_INCREMENTAL_METADATA_PREFLIGHT_PASSED_NOT_STARTED',
        at=datetime.datetime.now(datetime.timezone.utc).isoformat(), config=pin(HERE/'config.json'),
        policy=pin(HERE/'policy.json'), sources=source_refs, state_dir=str(state),
        reused_existing=existing, pending=pending, pending_tasks=122, total_tasks=126,
        unchanged_existing_task_count=4, unchanged_scope_sha256=versions['scope_sha256'],
        input_control_pins=list(controls.values()), code_pins=list(code.values()), prepared_metadata=observed_ref,
        resources=resources, existing_SQLite_mode='ro/query_only', scheduler_or_formula_started=False,
        sqlite_written=False, activation_changed=False, output_root_changed=False,
        numeric_body_opens=0, formal_credit=0, efficacy_authorized=False,
        limits=['Prepared payload bytes are not rehashed in metadata preflight; original worker must hash same consumed buffer.',
                'No unified runtime slot reservation was performed; parent must sequence this run with current producers.',
                'Existing four passed tasks are reused by exact identities; this report is not independent numeric reacceptance.'])
    save('READY.json', result)
    print(json.dumps(dict(status=result['status'], existing=4, pending=122,
                          prepared_files=len(observed), numeric_body_opens=0), ensure_ascii=False))


if __name__ == '__main__':
    try:
        main()
    except Exception as error:
        save('FAILURE.json', dict(status='PREPARATION_FAILED', error=repr(error), scheduler_or_formula_started=False,
                                  sqlite_written=False))
        raise
