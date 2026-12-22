"""Publish only the frozen pair interface and observed predecessor evidence."""
from datetime import datetime, timezone
from difflib import unified_diff
import json
from pathlib import Path
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from prepare import HERE, LANES, MONTH, PY, REAL_LOCK, W27, checked, guard, load, need, pin, read, seal
from pair_parent import observed_openers


def worker(previous):
    path = checked(previous)
    old = path.read_text()
    body = old
    for a,b in [('released 33/2016 pair branch','released 36/2016 pair branch'),
                ("'SCOPE':MONTH,'YEAR':2016,'BUCKET':33","'SCOPE':MONTH,'YEAR':2016,'BUCKET':36")]:
        need(body.count(a)==1,'ORIGINAL_MONTHLY_WORKER_NOT_EXACT')
        body = body.replace(a,b)
    target = HERE/'month_worker.py'
    compile(body,str(target),'exec')
    with target.open('x') as f:
        f.write(body)
    with (HERE/'MONTH_WORKER.diff').open('x') as f:
        f.writelines(unified_diff(old.splitlines(keepends=True),body.splitlines(keepends=True),
                                  str(path),str(target)))
    return pin(target)


def predecessor(prior, installed):
    f = LANES/'fiscal/wave17'
    stage = read(f/'STAGING.json')
    folder = f/'moderator_native_launch'
    launch_ref = pin(folder/'LAUNCH.json')
    launch = read(checked(launch_ref))
    pid = launch['pid']
    probe = subprocess.run([str(PY),'-I','-B','-c',
        "import json,sys;sys.path.insert(0,sys.argv[1]);from pair_parent import runtime; "
        "_,identity,_=runtime(json.loads(sys.argv[2]));print(json.dumps(identity(int(sys.argv[3]))))",
        str(W27.parent/'wave17'),json.dumps(installed),str(pid)],capture_output=True,text=True,timeout=20)
    need(probe.returncode==0,'PROCESS_IDENTITY_PROBE_FAILED '+probe.stderr)
    info = REAL_LOCK.stat()
    lock = dict(path=str(REAL_LOCK),device=info.st_dev,inode=info.st_ino)
    openers = observed_openers(REAL_LOCK)
    live = json.loads(probe.stdout)
    argv = subprocess.run(['ps','-ww','-p',str(pid),'-o','command='],capture_output=True,text=True)
    scope = 'fiscal162.201812.201901'
    need(launch['scope']==stage['scope']==scope and stage['shared_lock']==lock
         and launch['stage']==pin(f/'STAGING.json') and launch['order']==pin(f/'CONTROLLER_ORDER.json'),
         'FISCAL_WAVE17_SCOPE_OR_LOCK_DRIFT')
    if pid in openers:
        need(live and argv.returncode==0 and argv.stdout.strip().endswith(' '+' '.join(launch['argv'][1:])),
             'FISCAL_CURRENT_OWNER_IDENTITY_DRIFT')
    paths = {'compute_wait':f/'run-001/compute.exit.json','B_wait':f/'run-001/check.exit.json',
             'parent_wait':folder/'WAIT.json','comparison':f/'VERIFICATION.json',
             'formal':f/'formal_post_candidate/FORMAL_ACCEPTANCE.json'}
    return {'prior_closed_pair':prior,'fiscal':{'scope':scope,'lock':lock,'pid':pid,'identity':live,
          'launch':launch_ref,'stage':launch['stage'],'order':launch['order'],
          'observed_openers':openers,'observed_holding_exact_inode':pid in openers,
          'ps':argv.stdout.strip(),'published':{k:pin(v) if v.is_file() else None for k,v in paths.items()},
          'current_release_evidence_inferred':False},
          'required_order':'Last original pair released and posted, then actual scheduled Cross26/Fiscal17 evidence and releases, then main sign-off.',
          'real_slot_issued':False,'any_lock_opened':False,'at':datetime.now(timezone.utc).isoformat()}


def main():
    sys.addaudithook(guard({},[]))
    ctrl_ref, admission = [pin(HERE/name) for name in ('MONTH_CONTROL.json','INPUT_AND_NATIVE_ADMISSION.json')]
    c,ad = read(checked(ctrl_ref)),read(checked(admission))
    m = c['month']
    need(m['scope']==ad['scope']==MONTH and ad['bound_control']==ctrl_ref,'MONTH_NOT_ADMITTED')
    prior = read(checked(m['source']))['previous_33_2016']
    base = pin(W27/'RELEASE.json')
    original = read(checked(base))
    source = original['files']['proven_parent']
    checked(source)
    status = seal(HERE/'CURRENT_PREDECESSOR_READBACK.json',predecessor(prior,c['installed']))
    interface = {'status':'MONTH_READY_FOR_EXACT_PUBLISHED_DAILY_BINDING','scope':MONTH,'monthly':m,
        'month_control':ctrl_ref,'monthly_admission':admission,'installed':c['installed'],'receipt_code':c['receipt_code'],
        'resource':c['resource'],'shared_lock':str(REAL_LOCK),'prior_closed_pair':prior,
        'prior_production_version':base,'original_parent_source':source,'month_worker':worker(original['files']['month_worker.py']),
        'month_worker_diff':pin(HERE/'MONTH_WORKER.diff'),'predecessor_readback':status,
        'callbacks':{'parent_module':'controller_hooks.py','daily_prepare_before_month':[
          'control_plan','projection','expected','producer_preflight','production_plan','installed_final_plan'],
          'daily_native_action':'run-inherited','monthly_dispatch_file':'MONTH_DISPATCH.json'},
        'unbound_peer':True,'controller_slot_issued':False,'production_started':False,
        'shared_lock_opened':False,'formal_write':False}
    print(json.dumps(seal(HERE/'PAIR_INTERFACE.json',interface),ensure_ascii=False))


if __name__=='__main__':
    main()
