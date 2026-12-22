"""Run the frozen OTHER39 pair checker on the original 2016 segment."""
import json
import os
from pathlib import Path
import sys
from types import FunctionType
from zoneinfo import ZoneInfo
from datetime import datetime

HERE = Path(__file__).resolve().parent
PROJECT = HERE.parents[4]
FACTOR = PROJECT / '因子研究与量化选股'
GOAL = FACTOR / 'Goal接手推进_2026-12-03'
QUEUE = GOAL / 'cross26_2013_2023_segmented_production_queue_v1/plans/2016'
SEGMENT = QUEUE / 'segments/000_008'
PROGRAM = GOAL / 'cross26_block_continuation_candidate_v6'
BRIDGE = GOAL / 'cross26_2013_2023_execution_bridge_v1'

sys.path[:0] = [str(PROGRAM), str(BRIDGE)]
from receipts import collect_receipt, doc, pin, program_contract
import binding

assert Path(binding.__file__) == BRIDGE / 'binding.py'


def save(path, content):
    with path.open('x', encoding='utf8') as handle:
        json.dump(content, handle, ensure_ascii=False, indent=2)
        handle.write('\n')


def main(readback_only):
    attempt = HERE / 'replay_2016_000_008'
    if not readback_only:
        attempt.mkdir()
    old_completion = pin(SEGMENT / 'COMPLETED.json')
    old_item = doc(old_completion)['validated_group']
    old_plan = doc(old_item['validation_plan'])
    old_proof = doc(old_item['proof'])
    old_exit, old_launch = (doc(old_item[key]) for key in ('check_exit', 'check_launch'))
    assert collect_receipt(old_item, old_proof, old_exit, old_launch) == old_plan
    assert old_plan['scope']['bucket'] == 0 and old_plan['scope']['year'] == '2016'
    assert old_plan['offsets'] == [0, 8]

    plan = doc(old_item['validation_plan'])
    invocation = plan['validation_invocation']
    wrapper, target = (attempt / name for name in ('PLAN_REF.json', 'validated'))
    invocation.update(plan_ref_file=str(wrapper), target=str(target))
    for field in ('expected_validation_argv', 'expected_runtime_argv'):
        invocation[field][-2:] = [str(wrapper), str(target)]
    assert plan | {'validation_invocation': old_plan['validation_invocation']} == old_plan
    path = attempt / 'PLAN.json'
    if not readback_only:
        save(path, plan)
        save(wrapper, pin(path))
    ref = pin(path)
    assert doc(ref) == plan
    argv = program_contract(plan, ref)
    if not readback_only:
        for name in ('OMP_NUM_THREADS', 'OPENBLAS_NUM_THREADS', 'MKL_NUM_THREADS',
                     'VECLIB_MAXIMUM_THREADS', 'NUMEXPR_NUM_THREADS', 'ARROW_NUM_THREADS'):
            os.environ[name] = '2'
        factory = binding.C.supervisor_factory
        supervisor = FunctionType(factory.__code__, factory.__globals__ | {'H': attempt})(
            GOAL / 'fiscal_partial_recovery/supervise.py'
        )
        supervisor.EXACT_ARGV = argv
        supervisor.phase('cross26.00.2016.segment.000_008.replay', 'check')

    task = 'cross26.00.2016.segment.000_008.replay'

    native = attempt / 'native' / task
    item = dict(proof=pin(target / 'PAIR_VALIDATION.json'), validation_plan=ref,
                expected_validation_argv=argv, check_launch=pin(native / 'check.launch.json'),
                check_exit=pin(native / 'check.exit.json'))
    proof = doc(item['proof'])
    assert collect_receipt(item, proof, doc(item['check_exit']), doc(item['check_launch'])) == plan
    for field in ('kind', 'scope', 'request', 'gold', 'launch', 'exit', 'offsets',
                  'full_output_endpoints', 'keys', 'states', 'pairs'):
        assert proof[field] == old_proof[field], field
    assert proof['keys'] == 16016 and proof['states'] == {'HELD': 16016}
    old_partial, new_partial = (entry['partial_check'] for entry in (old_proof, proof))
    assert old_partial | {'path': new_partial['path']} == new_partial
    partial = doc(new_partial)
    assert partial == doc(old_partial)
    assert partial['independent_samples'] == 38 and partial['differences'] == 0
    assert not proof['full_year_pass']
    gold = doc(plan['gold'])
    request = doc(plan['request'])
    blocks, total = supervisor_blocks(request, plan['offsets'])
    dates = {day for block in blocks.values() for day in block}
    gold_cases = [case for case in gold['values'] if case['key'][0] in dates]
    assert len(gold_cases) == len({tuple(case['key']) for case in gold_cases}) == 38
    assert all(case['state'] == 'HELD' and case['raw'] is None for case in gold_cases)
    save(attempt / 'FIXED_CASES.json', [dict(key=case['key'], state=case['state'],
                                          held_reasons=case['held_reasons'])
                                     for case in gold_cases])
    actual = doc(item['check_exit'])
    save(attempt / 'REPLAY.json', dict(
        status='ORIGINAL_PAIR_CHECK_REPLAY_PASSED', at=datetime.now(ZoneInfo('Australia/Melbourne')).isoformat(),
        scope_id='cross26.00.2016', covered_offset_dates=blocks, year_sessions=total,
        historical_completion=old_completion, historical_validation=old_item,
        historical_compute={'launch': plan['launch'], 'exit': plan['exit']},
        receipts=item, new_native=actual, new_log=pin(native / 'check.log'),
        old_native_logs=[pin(Path(plan['launch']['path']).with_name('compute.log')),
                         pin(Path(old_item['check_launch']['path']).with_name('check.log'))],
        checked_pair_members=proof['pairs'], receipt_ref=new_partial, receipt=partial,
        fixed_case_keys=pin(attempt / 'FIXED_CASES.json'),
        finite_arithmetic_samples=0, new_formal_credit=0, producer_runs=0
    ))


def supervisor_blocks(request, offsets):
    from pair_validation import inventory
    return inventory(request, offsets)


if __name__ == '__main__':
    assert sys.argv[1:] in ([], ['--readback'])
    main(sys.argv[1:] == ['--readback'])
