"""Read actual predecessor evidence and publish unsigned fields for the main controller."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
from queue_gate import DAY_PREDECESSOR,STD,STD_SCOPE,daily_module,facts
from pair_binding import CONTRACT,REAL_LOCK,need,pin,read,seal
from pair_parent import observed_openers,runtime


def main():
    c = read(CONTRACT)
    _,identity,_ = runtime(c['installed'])
    lock = read(STD/'MODERATOR_PREDECESSOR_RELEASE.json')['lock']
    x = facts(lock,identity,observed_openers(REAL_LOCK))
    prior = daily_module(c['daily']['launcher']).predecessor_facts()
    need(prior['scope']==DAY_PREDECESSOR and prior['completion_evidence']==x['prior_pair']
         and prior['pid']==x['prior_owner']['pid'] and prior['identity']==x['prior_owner']['identity'],
         'DAILY55_PREDECESSOR_AND_PARENT_RELEASE_DISAGREE')
    rows = [{'scope':DAY_PREDECESSOR,'pid':prior['pid'],'identity':prior['identity'],
             'unsigned_resolution':{'scope':DAY_PREDECESSOR,'disposition':'NATIVE_COMPLETE_AND_RELEASED',
                'completion_evidence':prior['completion_evidence'],'native_terminals':prior['native_terminals'],
                'actual_next_acquisition':x['actual_next_acquisition']},
             'formal_prior':prior['formal_receipt']},
            {'scope':STD_SCOPE,**x['slice_identity'],
             'unsigned_resolution':{'scope':STD_SCOPE,'disposition':'NATIVE_COMPLETE_AND_RELEASED',
                'completion_evidence':x['slice_result'],'native_terminals':x['slice_native_waits'],
                'slice_wait_and_close':x['slice_wait_and_close'],'slice_release':x['slice_release'],
                'year_revalidated':False,'formal_credit':0}}]
    proof = seal(HERE/'UNSIGNED_SLOT_MATERIAL.json',{'status':'REAL_PREDECESSOR_FACTS_READ_BACK_NO_SLOT_ISSUED',
         'release':pin(HERE/'RELEASE.json'),'contract':pin(CONTRACT),'pair':c['pair'],'shared_lock':lock,
         'decision':'RUN_MONTH33_2015_AND_DAILY55_2023_AFTER_VERIFIED_RELEASE',
         'queue_order_unsigned':rows,'readback':x,'has_controller_signature':False,'production_lock_opened':False,
         'native_production_started':False,'formal_write':False})
    print(json.dumps(proof,ensure_ascii=False))


if __name__=='__main__':
    main()
