"""Read actual predecessor artifacts and isolate refusal cases without opening the lock."""
from copy import deepcopy
from pathlib import Path
import json
import sys
from unittest.mock import patch

sys.path.insert(0,str(Path(__file__).resolve().parent))
from pair_binding import CONTRACT, FISCAL_SCOPE, HERE, PRIOR, checked, need, pin, read, seal
import fiscal_recovery
import joint_queue
from test_queue import rejected


def actual_arguments(queue):
    route = queue['fiscal_recovery']
    refs = route['evidence']
    data = {k:read(checked(v)) for k,v in refs.items()}
    live,final = data['identity'],data['final']
    fiscal_entry = {'scope':FISCAL_SCOPE,'pid':live['pid'],'identity':live['identity']}
    fiscal = {'completion_evidence':refs['recovered'],'admission':final['actual_admission'],
              'parent_wait':refs['parent_wait'],'lock_release':refs['lock_release'],
              'native_terminals':{k:[v['wait']] for k,v in final['native'].items()},
              'recovery':{'publication_failure':refs['failure'],'final_verification':refs['final'],
                          'formal_receipt':pin(Path(route['formal_receipt']))}}
    active = read(checked(queue['technical_active']))
    tech_job = Path(queue['technical_job'])
    technical_entry = {'scope':active['scope'],'pid':active['controller_pid'],
                       'identity':active['lock_openers'][str(active['controller_pid'])]['identity']}
    technical_done = final['actual_technical_predecessor']
    technical = {'active_binding':queue['technical_active'],'completion_evidence':technical_done['native_wait'],
                 'native_terminals':{k:[v] for k,v in technical_done['phases'].items()},
                 'full_year_receipt':pin(Path(technical_done['phases']['check']['path']).with_name('receipt.json')),
                 'parent_wait':pin(tech_job/'WAIT.json'),'lock_release':pin(tech_job/'RELEASE.json')}
    return fiscal_entry,fiscal,technical_entry,technical


def main():
    label, = sys.argv[1:]
    root = HERE/'synthetic'/label/'fiscal_recovery'
    need(root.resolve()==root and root.parent.parent==HERE/'synthetic','ONLY_LOCAL_FISCAL_TEST_OUTPUT')
    root.mkdir(parents=True)
    contract = read(CONTRACT)['queue']
    lock = contract['lock']
    from pair_parent import observed_openers
    openers = observed_openers(Path(lock['path']))
    # The original child and first predecessor are genuine. No order, dispatch, or real lease is created here.
    entry,own,tech_entry,tech = actual_arguments(contract)
    def read_identity(pid):
        import subprocess
        row = subprocess.run(['/bin/ps','-p',str(pid),'-o','pid='],capture_output=True,text=True,timeout=5)
        return None if not row.stdout.strip() else tuple(known.get(pid,('observed PID',)))
    known = {e['pid']:e['identity'] for e in (entry,tech_entry)}
    def verify(current):
        return joint_queue.fiscal(entry,current,contract,lock,read_identity,openers)
    f0,end,fiscal = verify(own)
    t0,t1,tech_evidence = joint_queue.technical(tech_entry,tech,contract,lock,read_identity,openers)
    prior = read(checked(contract['daily55_predecessor']))
    previous = read(checked(prior['completion_evidence']))
    need(prior['scope']==PRIOR and previous['status']=='PASS_PAIR'
         and previous['shared_fd_closed'] and previous['drain']['all_other_openers_gone']
         and joint_queue.time(previous['drain']['at'])<=t0<=t1<=f0<=end,'ACTUAL_FIRST_AND_SUCCESSOR_ORDER')
    refusals = {}
    incomplete = deepcopy(own)
    del incomplete['recovery']['formal_receipt']
    refusals['no_official_receipt'] = rejected(lambda:verify(incomplete),'FISCAL_OFFICIAL_ADOPTION_RECEIPT_REQUIRED')
    substituted = deepcopy(own)
    substituted['recovery']['formal_receipt'] = contract['fiscal_recovery']['evidence']['review']
    refusals['private_copy_is_not_posting'] = rejected(lambda:verify(substituted),'FISCAL_OFFICIAL_ADOPTION_RECEIPT_REQUIRED')
    synthetic_wait = seal(root/'SYNTHETIC_EXIT_1.json',{'source':'ACTUAL_PARENT_WAIT','native_exit':1,'pid':93356})
    substituted = own|{'parent_wait':synthetic_wait}
    refusals['random_exit_1'] = rejected(lambda:verify(substituted),'FISCAL_RECOVERY_MUST_BIND_ACTUAL_THREE_EVIDENCE_ROUTES')
    substituted = own|{'lock_release':synthetic_wait}
    refusals['synthetic_release'] = rejected(lambda:verify(substituted),'FISCAL_RECOVERY_MUST_BIND_ACTUAL_THREE_EVIDENCE_ROUTES')
    fiscal_root,route,refs,data = fiscal_recovery.loaded(contract)
    for name,key,field,value,reason in (
        ('wrong_recovery_year','final','scope','fiscal162.201808.201809','FISCAL_RECOVERY_EXACT_NATIVE_OUTPUT_EVIDENCE'),
        ('wrong_released_inode','lock_release','inode',-1,'FISCAL_ACTUAL_SAME_INODE_FAILURE_RELEASE_REQUIRED'),
        ('altered_original_exit','parent_wait','native_exit',0,'FISCAL_EXACT_REJECTED_PARENT_IDENTITY_AND_EXIT_1')):
        invalid = deepcopy(data)
        invalid[key][field] = value
        with patch.object(fiscal_recovery,'loaded',return_value=(fiscal_root,route,refs,invalid)):
            refusals[name] = rejected(lambda:verify(own),reason)
    standard = deepcopy(own)
    del standard['recovery']
    refusals['exit1_cannot_take_zero_exit_branch'] = rejected(lambda:verify(standard),'FISCAL_ORIGINAL_VERIFICATION_MISSING')
    candidate = {'status':'PASS_ACTUAL_PREDECESSORS_READ_ONLY_AND_ISOLATED_REFUSALS','scope':FISCAL_SCOPE,
                 'previous_daily_pair':prior['completion_evidence'],'technical':tech_evidence,'fiscal':fiscal,
                 'actual_close_order':[t1.isoformat(),f0.isoformat(),fiscal['closure_at'],fiscal['transaction_at']],
                 'recorded_parent_native_exit':1,'ordered_predecessors':[prior['scope'],tech_entry['scope'],entry['scope']],
                 'unissued_predecessor_data':{'technical_owner':tech_entry,'technical_fields':tech,
                                              'fiscal_owner':entry,'fiscal_fields':own},
                 'isolated_refusals':refusals,'production_lock_opened':False,'real_job_started':False,'formal_written':False,
                 'authorization_issued':False}
    print(json.dumps(seal(root/'RECOVERY_ACCEPTANCE.json',candidate),ensure_ascii=False))


if __name__=='__main__':
    main()
