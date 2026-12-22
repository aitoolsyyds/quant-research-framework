"""Bind a published peer into the proven parent protocol without launching a job."""
import argparse
from difflib import unified_diff
import json
from pathlib import Path
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
from prepare import FILES, HERE, HIST, MONTH, MONTHLY, OWNER, PY, REAL_LOCK, W25, checked, guard, need, pin, read, seal

PAST = 'mp36_dp56_20261208_recovered_v3'
PHASES = ('control_plan','projection','expected','producer_preflight','production_plan','installed_final_plan')


def worker_from_prior(release, verify):
    source = checked(release['files']['month_worker.py'])
    original = source.read_text()
    fields = [('released 36/2015 pair branch','released 43/2015 pair branch'),
              ("'SCOPE':MONTH,'YEAR':2015,'BUCKET':36","'SCOPE':MONTH,'YEAR':2015,'BUCKET':43")]
    current = original
    for a,b in fields:
        need(current.count(a)==1,'PROVEN_MONTH_WORKER_CHANGED')
        current = current.replace(a,b)
    out = HERE/'month_worker.py'
    compile(current,str(out),'exec')
    diff = ''.join(unified_diff(original.splitlines(keepends=True),current.splitlines(keepends=True),
                               fromfile=str(source),tofile=str(out)))
    for file,body in ((out,current),(HERE/'MONTH_WORKER.diff',diff)):
        if verify:
            need(file.read_text()==body,'MONTH_WORKER_CHANGED')
        else:
            with file.open('x') as f:
                f.write(body)
    return pin(out)


def month_material():
    control_ref = pin(HERE/'MONTH_CONTROL.json')
    audit_ref = pin(HERE/'INPUT_AND_NATIVE_ADMISSION.json')
    control,audit = map(lambda ref:read(checked(ref)),(control_ref,audit_ref))
    m = control['month']
    need(audit['bound_control']==control_ref and m['scope']==audit['scope']==MONTH
         and Path(m['owner'])==OWNER and not any((OWNER/n).exists() for n in FILES),
         'FRESH_MONTHLY_CONTROL_REQUIRED')
    plan = read(checked(control['native_empty_plan']))
    need(plan['native_exit']==0 and plan['inert_child_exit']==78,'EXACT_MONTH_PLAN_NOT_PASSED')
    queue = read(checked(m['source']))
    prior = queue['previous_36_2015']
    prior_result = read(checked(prior['pair']))
    parent = read(checked(prior['parent_wait']))
    acquisition = read(checked(prior['pair_acquisition']))
    need(parent['controller_result']==prior['pair'] and parent['native_exit']==0 and
         prior_result['status']=='PASS_PAIR' and prior_result['shared_fd_closed']
         and not prior_result['drain']['other_openers'] and acquisition['lock']==str(REAL_LOCK),
         'PREVIOUS_REAL_JOINT_DRAIN_NOT_PROVEN')
    return control,audit,control_ref,audit_ref,prior


def stage(verify):
    control,_,month_ref,audit_ref,prior = month_material()
    release_ref = pin(W25/'RELEASE_V3.json')
    release = read(checked(release_ref))
    old = read(checked(release['files']['wave24_release']))
    base = old['files']['coordinator']
    checked(base)
    worker = worker_from_prior(release,verify)
    interface = {'status':'MONTH_READY_FOR_EXACT_PUBLISHED_DAILY_BINDING','monthly':control['month'],
                 'month_control':month_ref,'monthly_admission':audit_ref,'installed':control['installed'],
                 'receipt_code':control['receipt_code'],'resource':control['resource'],'shared_lock':str(REAL_LOCK),
                 'prior_closed_pair':prior,'prior_production_version':release_ref,'original_parent_source':base,
                 'month_worker':worker,'month_worker_diff':pin(HERE/'MONTH_WORKER.diff'),
                 'callbacks':{'parent_module':'controller_hooks.py','daily_prepare_before_month':list(PHASES),
                              'daily_native_action':'run-inherited','monthly_dispatch_file':'MONTH_DISPATCH.json'},
                 'unbound_peer':True,'production_started':False,'shared_lock_opened':False,'formal_write':False}
    p = HERE/'PAIR_INTERFACE.json'
    if verify:
        need(read(p)==interface,'MONTHLY_PAIR_INTERFACE_DRIFT')
        return pin(p)
    return seal(p,interface)


def paired_contract(month_interface, day_binding, peer_review):
    m,d,review = (read(checked(ref)) for ref in (month_interface,day_binding,peer_review))
    day = d['daily']
    need(review['pair_daily_binding']==day_binding and review['scope']==day['scope']
         and day['scope'].startswith('other39-daily6.') and d['candidate_precheck_passed']
         and not d['controller_slot_supplied'] and not review['production_started']
         and not review['formal_write'] and not review['real_shared_lock_opened'],
         'DAILY_EXACT_READ_ONLY_INTERFACE_REQUIRED')
    need(m['installed']==d['installed'] and m['shared_lock']==d['lock']==str(REAL_LOCK)
         and tuple(d['preparation_phases'])==PHASES,'DAILY_INSTALLED_VERSION_OR_PHASE_DRIFT')
    monthly_compatibility = review['monthly_compatibility']
    need(monthly_compatibility['monthly_interface']==month_interface
         and monthly_compatibility['monthly_scope']==m['monthly']['scope']==MONTH
         and monthly_compatibility['monthly_owner']==m['monthly']['owner']
         and monthly_compatibility['daily_owner']==day['owner']
         and monthly_compatibility['daily_private_lock']==day['private_lock']
         and monthly_compatibility['monthly_private_lock']==m['monthly']['private_lock']
         and monthly_compatibility['prepared_market_paths_overlap']==0,'EXACT_PAIR_OWNER_OR_CACHE_SEPARATION')
    control = read(checked(day['staging']))
    need(control['scope']==day['scope'] and control['launcher']==day['launcher']
         and control['board']==day['owner'] and not Path(day['owner']).exists(),'DAILY_PLAN_ALREADY_OWNED_OR_DRIFTED')
    locked = [m['monthly']['private_lock'],day['private_lock'],str(REAL_LOCK)]
    owner_m,owner_d = (Path(v['owner']) for v in (m['monthly'],day))
    need(len(set(locked))==3 and owner_m.resolve()==owner_m and owner_d.resolve()==owner_d
         and not owner_d.is_relative_to(owner_m) and not owner_m.is_relative_to(owner_d),'INDEPENDENT_PAIR_OUTPUT_AND_LEASES')
    union = {'rss':m['resource']['work_resource']['rss_bytes']+control['caps']['rss_bytes'],
             'threads':m['resource']['work_resource']['threads']+control['caps']['threads'],
             'output_bytes':m['resource']['work_resource']['output_bytes']+control['caps']['output_bytes'],
             'disk_reserve':control['caps']['min_free_disk_bytes']}
    need(tuple(union.values())==tuple(monthly_compatibility[k] for k in
         ('paired_rss_bytes','paired_threads','paired_output_bytes','reserve_before_outputs')),'JOINT_DECLARED_RESOURCE_DRIFT')
    last = read(checked(review['predecessor']))
    need(last['completion_evidence']==m['prior_closed_pair']['pair'],'DAILY_PREDECESSOR_DIFFERS_FROM_PREVIOUS_REAL_PAIR')
    for ref in (day['launcher'],day['native_control']):
        checked(ref)
    return {'pair':[day['scope'],MONTH],'month':m['monthly'],'daily':day,'installed':m['installed'],
            'receipt_code':m['receipt_code'],'resource_group':union,'real_shared_lock_path':str(REAL_LOCK),
            'monthly_interface':month_interface,'daily_binding':day_binding,'daily_interface_verification':peer_review,
            'daily_predecessor':review['predecessor'],'original_parent_source':m['original_parent_source'],
            'month_worker':m['month_worker'],'no_production_order_issued_here':True}


def pair(half, evidence, out):
    peer_home = MONTHLY.parent/'daily6'
    binding, review = (Path(p).resolve() for p in (half,evidence))
    need(binding.parent==review.parent and binding.parent.parent==peer_home
         and binding.name=='PAIR_DAILY_BINDING.json' and review.name=='INTERFACE_VERIFICATION.json',
         'PUBLISHED_DAILY_INTERFACE_REQUIRED')
    out = Path(out).resolve()
    need(out.parent==HERE,'PAIR_OUTPUT_OUTSIDE_WAVE')
    c = paired_contract(pin(HERE/'PAIR_INTERFACE.json'),pin(binding),pin(review))
    check = subprocess.run([str(PY),'-I','-B',c['daily']['launcher']['path'],'run-inherited','--help'],
                           capture_output=True,text=True,timeout=30)
    need(check.returncode==0 and all(flag in check.stdout for flag in ('--slot','--slot-sha256','--production-lease-fd')),
         'DAILY_INHERITED_LAUNCHER_ARGV_DRIFT')
    c['read_only_launcher_help'] = {'exit':check.returncode,'stdout':check.stdout}
    return seal(out,c)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest='mode',required=True)
    for label in ('stage','verify'):
        commands.add_parser(label)
    binder = commands.add_parser('bind')
    for flag in ('--daily-binding','--daily-verification','--output'):
        binder.add_argument(flag,required=True,type=Path)
    args = parser.parse_args()
    need(sys.flags.isolated and sys.flags.dont_write_bytecode,'USE_EXACT_PYTHON_I_B')
    sys.addaudithook(guard({},[]))
    ref = pair(args.daily_binding,args.daily_verification,args.output) if args.mode=='bind' else stage(args.mode=='verify')
    print(json.dumps(ref,ensure_ascii=False))


if __name__=='__main__':
    main()
