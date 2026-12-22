"""Read the genuine technical closure and exercise fiscal and signed-queue gates in isolation."""
from datetime import datetime, timezone
import json
from pathlib import Path
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import admission as gate
from dependency_audit import LANES, W22
from pair_parent import REAL_LOCK,need,observed_openers,pin,read,runtime,seal


def refuse(call,expected):
    try:
        call()
    except (ValueError,KeyError) as error:
        need(expected in str(error),'UNEXPECTED_ADMISSION_REFUSAL '+str(error))
        return str(error)
    raise ValueError('REQUIRED_REFUSAL_MISSING '+expected)


def rebound(function,**bindings):
    return FunctionType(function.__code__,function.__globals__|bindings,function.__name__,
                        function.__defaults__,function.__closure__)


def synthetic_fiscal(root,original_tech):
    root.mkdir()
    owner = root/'run-001'
    owner.mkdir()
    t0,t1,t2,t3,t4 = [f'2026-12-08T03:50:0{i}+00:00' for i in range(5)]
    lock_path = root/'synthetic.lock'
    lock_path.touch()
    st = lock_path.stat()
    lock = {'path':str(lock_path),'device':st.st_dev,'inode':st.st_ino}
    scope = gate.FS
    subject = 345670
    identity = [subject,'synthetic-fiscal-owner']
    stage = seal(root/'STAGING.json',{'baseline':{'task_identity':'SYNTHETIC_FISCAL_ONLY'}})
    order = seal(root/'CONTROLLER_ORDER.json',{'scope':scope,'issuer_chat':'SYNTHETIC_FIXTURE_ISSUER',
         'status':'RELEASED_FOR_THIS_SCOPE','start_at':t0,'shared_lock':lock,'staging':stage,'technical_completion':{'synthetic':True}})
    seal(owner/'admission.json',{'staged':stage,'lock_device':st.st_dev,'lock_inode':st.st_ino,
         'predecessors':{'controller_order_receipt':order,'technical_completion':{'synthetic':True}}})
    ended = {}
    for index,phase in enumerate(('compute','check'),1):
        pid = subject+index
        launched = seal(owner/f'{phase}.launch.json',{'pid':pid})
        ended[phase] = [seal(owner/f'{phase}.exit.json',{'pid':pid,'exit_code':0,'source':'OWN_SUBPROCESS_WAIT','at':t1,'launched':launched})]
        seal(owner/f'{phase}.identity.json',{'pid':pid,'ppid':subject,'staged_sha256':stage['sha256'],
                                             'inherited_lock_device':st.st_dev,'inherited_lock_inode':st.st_ino})
    final = seal(owner/'final_live_readback.json',{'task_identity':'SYNTHETIC_FISCAL_ONLY'})
    native = seal(root/'PARENT_WAIT_TEST_ONLY.json',{'pid':subject,'identity':identity,'source':'OWN_SUBPROCESS_WAIT','exit_code':0,'exited_at':t2})
    probe = {'method':'EXCLUSIVE_NONBLOCKING_ACQUIRE_AND_CLOSE','pid':subject+3,'acquired':True,'closed':True,
             'acquired_at':t3,'closed_at':t4,'native_parent_wait':native,'observed_other_openers_after_close':[],**lock}
    post = seal(root/'RELEASE_TEST_ONLY.json',probe)
    proof = {'scope':scope,'issuer_chat':'SYNTHETIC_FIXTURE_ISSUER','scheduling_only':True,'disposition':'NATIVE_COMPLETE_AND_RELEASED',
             'original_fiscal_order':order,'staging':stage,'supervisor_wait':native,'release_probe':post,
             'completion_evidence':final,'native_terminals':ended}
    entry = {'scope':scope,'pid':subject,'identity':identity,'verified_terminal_and_release':seal(root/'FISCAL_FIXTURE.json',proof)}
    configured = {'FISCAL':root,'FRUN':owner,'FORDER':root/'CONTROLLER_ORDER.json','FSTAGE':root/'STAGING.json',
                  'ISSUER':'SYNTHETIC_FIXTURE_ISSUER','REAL_LOCK':lock_path}
    original_order = rebound(gate.active_fiscal_order,**configured)
    policy = rebound(gate.actual_fiscal,**(configured|{'active_fiscal_order':original_order,
                                                       'release':rebound(gate.release,REAL_LOCK=lock_path)}))
    policy(entry,proof,lock,lambda _:None,[])
    negatives = {'child_still_holding':refuse(lambda:policy(entry,proof,lock,lambda _:None,[subject+2]),'FISCAL_NATIVE_PHASE'),
                 'live_parent_identity':refuse(lambda:policy(entry,proof,lock,lambda _:tuple(identity),[]),'FISCAL_OWN_WAIT_AFTER_B_REQUIRED'),
                 'wrong_order':refuse(lambda:policy(entry,proof|{'original_fiscal_order':stage},lock,lambda _:None,[]),'FISCAL_SIGNED_ORDER_OR_VERSION'),
                 'missing_check_wait':refuse(lambda:policy(entry,proof|{'native_terminals':ended|{'check':[]}},lock,lambda _:None,[]),'EXACT_FISCAL_NATIVE_WAIT_PATH')}
    tech_record = original_tech | {'issuer_chat':'SYNTHETIC_FIXTURE_ISSUER','disposition':'NATIVE_COMPLETE_AND_RELEASED'}
    former = original_tech['former_owner']
    t = {'scope':gate.TS,'pid':former['pid'],'identity':former['identity'],
         'verified_terminal_and_release':seal(root/'TECHNICAL_FIXTURE_PRESERVE_ISSUES.json',tech_record)}
    joint = {'predecessors':[t,entry],'shared_lock':lock}
    full = rebound(gate.validate_live,ISSUER='SYNTHETIC_FIXTURE_ISSUER', actual_technical=lambda *_:original_tech,
                   actual_fiscal=policy,REAL_LOCK=lock_path)
    qualified = full(joint,lambda _:None,list_openers=lambda _:[])
    need(qualified['technical_status']=='ISSUES' and qualified['technical_numerical_failures']==3 and
         qualified['technical_formal_credit']==0,'QUEUE_GATE_MUST_NOT_UPGRADE_NUMERICAL_STATUS')
    fake = t | {'verified_terminal_and_release':seal(root/'ADULTERATED_TECHNICAL_FIXTURE.json',tech_record|{'technical_status':'PASS'})}
    negatives['technical_pass_relabeling'] = refuse(lambda:full(joint|{'predecessors':[fake,entry]},lambda _:None,list_openers=lambda _:[]),
                                                     'TECHNICAL_NUMERIC_FAILURE_OR_ORIGINAL_TERMINAL_CHANGED')
    negatives['reversed_queue'] = refuse(lambda:full(joint|{'predecessors':[entry,t]},lambda _:None,list_openers=lambda _:[]),
                                         'EXACT_TECHNICAL_THEN_FISCAL_PREDECESSOR_ORDER')
    return {'qualified_scheduling_only':qualified,'negative_cases':negatives,'fixture_only':True}


def main():
    contract = read(W22/'PAIR_CONTROL.json')
    _,identify,_ = runtime(contract['installed'])
    lock = read(gate.FORDER)['shared_lock']
    openers = observed_openers(REAL_LOCK)
    technical = gate.actual_technical(lock,identify,openers)
    need(technical['numerical_failures']==3 and technical['technical_status']=='ISSUES','REAL_ISSUES_WERE_NOT_PRESERVED')
    fiscal = {'original_fiscal_order':pin(gate.FORDER),'staging':pin(gate.FSTAGE)}
    refusal = refuse(lambda:gate.actual_fiscal({},fiscal,lock,identify,openers),'FISCAL_NATIVE_TERMINAL_NOT_AVAILABLE')
    check = synthetic_fiscal(HERE/'admission_fixture',technical)
    print(json.dumps(seal(HERE/'ADMISSION_REHEARSAL.json',{'status':'PASS_SCHEDULING_REGRESSION',
          'at':datetime.now(timezone.utc).isoformat(),'actual_technical':technical,'actual_fiscal_not_ready':refusal,
          'current_lock_openers_metadata_only':openers,'synthetic':check,'production_lock_opened':False,
          'market_compute_started':False,'formal_write':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
