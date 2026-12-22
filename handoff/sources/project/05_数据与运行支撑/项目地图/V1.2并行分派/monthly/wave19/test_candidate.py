"""Exercise the installed release, historical receipt wire format and inert exact plan."""
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

HERE = Path(__file__).resolve().parent
MONTHLY = HERE.parent
DEST = HERE/'installed/month-daily-pair-receipt-v2'
LEGACY = MONTHLY/'wave17'
sys.path.insert(0,str(DEST))
from pair_parent import PY, checked, load, load_release, need, pin, read, seal


def command(argv, code, message=None, timeout=15):
    p = subprocess.run([str(a) for a in argv],capture_output=True,text=True,timeout=timeout)
    need(p.returncode==code and (message is None or message in (p.stderr+p.stdout)),
         f'TEST_COMMAND_FAILED {p.returncode} {p.stderr} {p.stdout}')
    return {'argv':argv,'exit':p.returncode,'stdout':p.stdout,'stderr':p.stderr}


def locked_matrix(root, release, digest):
    rehearsal = load('_original_synthetic_pair_harness',LEGACY/'rehearse.py')
    rehearsal.HERE, rehearsal.RELEASE = DEST, DEST/'RELEASE.json'
    kit = load('_wave13_test_fixture',MONTHLY/'wave13/acceptance.py')
    earlier = read(MONTHLY/'wave13/RELEASE.json')
    results = {}
    for case in rehearsal.CASES:
        p = root/case
        lock = rehearsal.fixture(p,case,digest,kit,earlier)
        results[case] = rehearsal.run_case(p,case,digest,lock)
        print(case,results[case]['exit'],flush=True)
    busy = root/'external_busy'
    lock = rehearsal.fixture(busy,'success',digest,kit,earlier)
    with lock.open('rb') as held:
        fcntl.flock(held,fcntl.LOCK_EX)
        p = command(rehearsal.invocation(busy,digest),1,'BLOCKED_BEFORE_PAIR')
        need(not any((busy/'journal'/f'{n}.launch.json').exists() for n in ('month','daily','daily_prepare')),
             'EXTERNAL_OWNER_BUSY_STARTED_WORK')
    results['external_busy'] = p
    results['native_daily_boundary'] = rehearsal.contract_check(root)
    return results


def real_receipt(root, release):
    sys.path.insert(0,str(MONTHLY/'wave18'))
    import readonly_resume as readback
    readback.HERE = root
    original = load('_original_month_worker',checked(release['old_release']).parent/'month_worker.py')
    worker = load('_installed_month_worker',checked(release['source']['month_worker']))
    meta = read(MONTHLY/'wave16/MONTHLY_CONTROL.json')
    spec = read(checked(meta['year_readset']))
    paths = [Path(r['path']) for r in spec['prepared_payloads']+spec['B_payloads']+spec['public_references']]
    readback.installs_boundary(set(paths))
    src = checked(release['source']['frozen_month_verify'])
    product = readback.OUT/'producer_attempts/001/RESULT_READY.json'
    old = readback.CONTROLLER/'month.exit.json'
    b = readback.ATTEMPTS/'check-001/receipt.json'
    before = [pin(p) for p in (product,old,b)]
    saved = root/'VERIFIED.json'
    bad = readback.rejection(lambda:readback.replay(original,src,meta['node'],meta['year_readset'],saved,True),
                             'PIN_DRIFT '+str(product))
    readback.replay(worker,src,meta['node'],meta['year_readset'],saved)
    recovered = pin(saved)
    readback.replay(worker,src,meta['node'],meta['year_readset'],saved)
    need(pin(saved)==recovered and recovered['sha256']==readback.read(MONTHLY/'wave18/READBACK_EVIDENCE.json'
                                                                      )['recovered_verification']['sha256'],
         'INSTALLED_WORKER_RECOVERY_OUTPUT_DRIFT')
    checked_shape = readback.same_shape(original,worker)
    need(before==[pin(p) for p in (product,old,b)] and read(old)['native_exit']==1,'ORIGINAL_FAILURE_EVIDENCE_CHANGED')
    readback.HERE = root.parent
    return {'old_failed':bad,'production_ready':before[0],'historical_outer_exit':before[1],
            'original_B_receipt':before[2],'recovered':recovered,'negative_and_shape_tests':checked_shape}


def next_preview(root, release):
    root.mkdir()
    old = MONTHLY/'wave16/inert_monthly_plan'
    nxt = read(checked(release['next_monthly_control']))
    checked(nxt['node'])
    checked(nxt['year_readset'])
    node = read(checked(nxt['node']))
    deny = root/'deny_child.py'
    shutil.copyfile(old/deny.name,deny)
    config, policy = map(read,(old/'config.json',old/'policy.json'))
    target = root/'products/unwritten'
    config['scope']['scope_id'] = nxt['scope']
    task, = config['tasks']
    task.update({'id':nxt['scope'],'cwd':str(root),'inputs':[nxt['node'],nxt['year_readset'],release['next_monthly_control']],
                 'outputs':[str(target)]})
    policy.update({'state_dir':str(root/'state'),'output_roots':[str(target.parent)]})
    for entry in policy['entries']:
        label = entry['role']
        prefix = [str(PY),'-B','-u',str(deny)]
        task['command' if label=='compute' else 'check_command'] = prefix+[label,str(target)]
        entry.update({'cwd':str(root),'argv_prefix':prefix,'pins':[pin(PY,executable=True),pin(deny)],
                      'tail_regex':[label,re.escape(str(target))]})
    c,p = seal(root/'config.json',config),seal(root/'policy.json',policy)
    result = command([str(PY),'-B',release['installed']['scheduler']['path'],'--config',c['path'],'--policy',p['path'],'plan'],0)
    preview = json.loads(result['stdout'])
    need(preview['dry_run'] and len(preview['tasks'])==1 and not (root/'state').exists() and not target.exists()
         and node['task']['id']==nxt['scope'],'INERT_PREVIEW_CHANGED_STATE_OR_SCOPE')
    direct = command([str(PY),'-B',str(deny)],78)
    return {'result':result,'config':c,'policy':p,'direct_inert_child_refuses':direct,'real_native_identity':node['identity'],
            'dry_run_only_identity_differs':preview['tasks'][0]['identity']!=node['identity']}


def main():
    label, = sys.argv[1:]
    need(re.fullmatch('[a-z0-9_]+',label),'TEST_LABEL')
    root = HERE/'synthetic'/label
    root.mkdir(parents=True)
    digest = pin(DEST/'RELEASE.json')['sha256']
    release, manifest = load_release(digest)
    original_manifest = checked(release['old_release'])
    old_py = checked(read(original_manifest)['source']['parent'])
    install = command([str(PY),'-B',str(HERE/'publish_candidate.py')],0,'ALREADY_INSTALLED_IDENTICAL')
    builder = load('_isolated_candidate_installer',HERE/'publish_candidate.py')
    expected = builder.build()
    builder.DEST = root/'unknown_existing_version'
    builder.DEST.mkdir()
    try:
        builder.publish(expected)
    except ValueError as exc:
        need('UNKNOWN_OR_PARTIAL_VERSION_DIRECTORY' in str(exc) and not list(builder.DEST.iterdir()),'FOREIGN_INSTALL_ERROR_CHANGED')
        unknown = str(exc)
    else:
        raise ValueError('UNKNOWN_TARGET_WAS_MODIFIED')
    cli = [str(PY),'-I','-B',str(DEST/'pair_parent.py')]
    deny_real = command(cli+['real','--job','forbidden','--release-sha256',digest],75,'CANDIDATE_HAS_NO_PRODUCTION_SLOT')
    no_wrong_release = command(cli+['audit','--release-sha256','0'*64],75,'RELEASE_SHA_MISMATCH')
    historic_audit = command(cli+['audit','--release-sha256',digest],75,'EXISTING_OR_UNSAFE_NATIVE_OWNER')
    old_audit = command([str(PY),'-I','-B',str(old_py),'audit','--release-sha256',release['old_release']['sha256']],75,
                        'EXISTING_OR_UNSAFE_NATIVE_OWNER')
    wrong_fixture = command(cli+['synthetic','--job','forbidden','--fixture',str(root/'FIXTURE.json'),
                                 '--release-sha256',digest],75,'PAIR_REFUSED')
    matrix = locked_matrix(root,release,digest)
    preview = next_preview(root/'inert_33_2014',release)
    history = root/'real_receipt_replay'
    history.mkdir()
    replay = real_receipt(history,release)
    need(pin(original_manifest)==release['old_release'] and not (DEST/'controller_runs').exists(), 'OLD_SOURCE_CHANGED_OR_REAL_JOURNAL_CREATED')
    print(json.dumps(seal(root/'ACCEPTANCE.json',{'status':'PASS_ISOLATED_VERSION_AND_NEXT_CONTROL','release':manifest,
          'idempotent_install':install,'foreign_directory_refused':unknown,'real_mode_refused':deny_real,
          'wrong_release_refused':no_wrong_release,'historical_occupied_scope_refused':historic_audit,
          'legacy_entry_still_loads_original_release':old_audit,'wrong_fixture_refused':wrong_fixture,
          'native_process_regressions':matrix,'new_scope_native_empty_plan':preview,'installed_worker_actual_B_readback':replay,
          'production_started':False,'formal_ledger_written':False,'real_shared_lock_opened':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
