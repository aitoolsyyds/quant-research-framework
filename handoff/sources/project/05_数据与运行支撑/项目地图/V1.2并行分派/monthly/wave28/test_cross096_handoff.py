"""Run the original downstream gate with synthetic receipt projections."""
import ast
from datetime import timedelta
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
CROSS = HERE.parents[1]/'cross26/wave11'
sys.path.insert(0,str(CROSS))
import board096
import pair096 as original


def main():
    root = Path(sys.argv[1]).resolve()
    need = original.need
    need(root.is_relative_to(HERE/'synthetic'),'DOWNSTREAM_TEST_REQUIRES_SYNTHETIC_ROOT')
    pin = original.pin
    read = lambda path:json.loads(path.read_bytes())
    job = root/'controller_runs/job'
    contract = read(root/'contract.json')
    fixture = read(root/'CROSS096_FIXTURE_INPUT.json')
    pair = original.registered()
    release = pin(HERE/'RELEASE.json')
    deploy = read(HERE/'PAIR_CONTROL_BOUND.json')
    board = original.doc(board096.sealed_contract())
    need(board['observed_pair']==deploy['pair'],'ORIGINAL_BOARD_STATIC_PAIR_BINDING')
    need(board['actual_slot_orders'][1]==fixture['queue_order'] and board['pair_registrations']==list(pair)
         and {k:deploy['queue']['lock'][k] for k in ('path','device','inode')}
         ==original.doc(pair[1])['fiscal']['lock'],'ORIGINAL_BOARD_NEEDS_EXACT_PAIR_AND_LOCK')
    need(set(original.FIELDS)<fixture.keys() and release==pin(HERE/'RELEASE.json'),'CROSS096_HANDOFF_POINTERS')
    # Adapt only the synthetic receipt marker. The original time, pid, release, coverage and pin checks run unchanged.
    src = Path(original.__file__).read_text()
    fn, = [node for node in ast.parse(src).body if isinstance(node,ast.FunctionDef) and node.name=='verify']
    body = ast.get_source_segment(src,fn)
    needle = 'result["status"] == "PASS_PAIR" and result["production"]'
    need(body.count(needle)==1 and fixture['synthetic_fixture'],'DOWNSTREAM_GATE_SOURCE_DRIFT')
    body = body.replace(needle,'result["status"] == "PASS_PAIR" and result["production"] is False')
    expected = root/'EXPECTED_PAIR_INPUT.json'
    with expected.open('x') as file:
        json.dump({'pair':contract['pair'],'daily':contract['daily'],'monthly':contract['month'],
                   'synthetic_fixture':True},file)
    probe = root/'EXPECTED_PAIR_QUEUE.json'
    with probe.open('x') as file:
        json.dump({'fiscal':{'lock':contract['queue']['lock']},'synthetic_fixture':True},file)
    ns = vars(original)|{'MONTH':root,'registered':lambda:(pin(expected),pin(probe))}
    exec(compile(body,original.__file__+':isolated_only','exec'),ns)
    verify = ns['verify']
    live = contract['queue']['lock']|{'observed_open_pids':[]}
    floor = original.original.timestamp('2020-01-01T00:00:21+00:00')
    end = verify(fixture,live,floor)

    def denied(operation,reason):
        try:
            operation()
        except (ValueError,AssertionError) as error:
            need(reason in str(error),'UNEXPECTED_DOWNSTREAM_REFUSAL '+str(error))
            return str(error)
        raise AssertionError(reason)

    wrong_fiscal = dict(fixture,fiscal_terminal=read(job/'JOINT_SLOT.json')['predecessors'][0]['verified_terminal_and_release'])
    wrong_time = original.original.timestamp(read(job/'JOINT_SLOT.json')['start_at'])+timedelta(seconds=1)
    mismatch = {'wrong_fiscal_pointer':denied(lambda:verify(wrong_fiscal,live,floor),'PAIR_MUST_USE_THIS_FISCAL_TERMINAL'),
        'fiscal_later_than_pair':denied(lambda:verify(fixture,live,wrong_time),'ACTUAL_PAIR59_MONTH36_WAIT_OR_DRAIN_MISSING'),
        'wrong_physical_inode':denied(lambda:verify(fixture,live|{'inode':live['inode']+1},floor),
                                      'EXACT_REAL_PAIR59_MONTH36_RELEASE_REQUIRED')}
    print(json.dumps({'status':'PASS_ORIGINAL_CROSS096_PAIR_GATE_ON_MARKED_SYNTHETIC_EVIDENCE',
        'original_board':pin(Path(board096.__file__)),'original_pair_gate':pin(Path(original.__file__)),
        'original_staged_contract':pin(board096.CONTRACT),'actual_native_pair_output_available':False,
        'test_only_production_marker':True,'input':pin(root/'CROSS096_FIXTURE_INPUT.json'),
        'verified_after_actual_sandbox_release':end.isoformat(),'refusals':mismatch},ensure_ascii=False))


if __name__=='__main__':
    main()
