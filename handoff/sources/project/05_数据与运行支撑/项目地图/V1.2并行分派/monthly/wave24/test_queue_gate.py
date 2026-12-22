"""Exercise signed-order shape and four-day scope checks using fixture-only signatures."""
import json
from pathlib import Path
import sys
from types import FunctionType

HERE = Path(__file__).resolve().parent
sys.path.insert(0,str(HERE))
import queue_gate as q
from pair_binding import CONTRACT,need,pin,read,seal
from pair_parent import runtime


def refusal(fn,message):
    try:
        fn()
    except ValueError as exc:
        need(message in str(exc),'UNEXPECTED_REFUSAL '+str(exc))
        return str(exc)
    raise ValueError('MISSING_SAFE_REFUSAL '+message)


def main():
    label, = sys.argv[1:]
    need(label.isidentifier() and label.isascii(),'ISOLATED_FIXTURE_LABEL')
    root = HERE/('queue_gate_fixture_'+label)
    root.mkdir()
    source = read(HERE/'UNSIGNED_SLOT_MATERIAL.json')
    _,identify,_ = runtime(read(CONTRACT)['installed'])
    kwargs = {'ISSUER':'WAVE24_SYNTHETIC_FIXTURE_ISSUER'}
    verify = FunctionType(q.validate_live.__code__,q.validate_live.__globals__|kwargs)
    rows = source['queue_order_unsigned']
    def signed(i,name,**changes):
        x = rows[i]
        proof = seal(root/name,x['unsigned_resolution']|{'issuer_chat':kwargs['ISSUER'],'isolated_test_only':True}|changes)
        return {k:x[k] for k in ('scope','pid','identity')}|{'verified_terminal_and_release':proof}
    p,s = signed(0,'prior-fixture.json'),signed(1,'four-day-fixture.json')
    pair = {'predecessors':[p,s],'shared_lock':source['shared_lock']}
    result = verify(pair,identify)
    need(result['prior_pair']==source['readback']['prior_pair'] and result['slice_result']==source['readback']['slice_result']
         and result['year_revalidated'] is False and result['formal_credit']==0,'REGRESSION_CHANGED_PREDECESSOR_BOUNDARY')
    year = signed(1,'incorrect-full-year-fixture.json',year_revalidated=True)
    no_close = signed(1,'incorrect-release-fixture.json',slice_wait_and_close=rows[1]['unsigned_resolution']['completion_evidence'])
    no_parent = signed(0,'incorrect-prior-release-fixture.json',actual_next_acquisition=rows[0]['unsigned_resolution']['completion_evidence'])
    unchanged = pin(HERE/'UNSIGNED_SLOT_MATERIAL.json')
    tests = {
        'unsigned_not_dispatchable':refusal(lambda:q.validate_live(pair,identify),'SIGNED_PREDECESSOR_RELEASE_REQUIRED'),
        'reversed_order':refusal(lambda:verify(pair|{'predecessors':[s,p]},identify),'REQUIRE_PRIOR_PAIR_THEN_STD5_FOUR_DAY_SLICE_ONLY'),
        'promoted_full_year':refusal(lambda:verify(pair|{'predecessors':[p,year]},identify),'SIGNED_STD5_RELEASE_OR_FOUR_DAY_SCOPE_CHANGED'),
        'slice_close_missing':refusal(lambda:verify(pair|{'predecessors':[p,no_close]},identify),'SIGNED_STD5_RELEASE_OR_FOUR_DAY_SCOPE_CHANGED'),
        'prior_close_missing':refusal(lambda:verify(pair|{'predecessors':[no_parent,s]},identify),'SIGNED_ORIGINAL_PAIR_RELEASE_CHANGED')}
    need(pin(HERE/'UNSIGNED_SLOT_MATERIAL.json')==unchanged,'UNSIGNED_REAL_MATERIAL_CHANGED')
    print(json.dumps(seal(root/'EVIDENCE.json',{'status':'PASS','isolated_signature_namespace':kwargs['ISSUER'],
        'actual_predecessor_readback_with_mock_issuer':result,'refusals':tests,'production_lock_opened':False,
        'real_slot_issued':False,'formal_write':False}),ensure_ascii=False))


if __name__=='__main__':
    main()
