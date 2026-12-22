"""Read-only controller preflight. Does not run jobs or enforce global Hooks."""
import argparse
import json
from pathlib import Path

STATE = Path(__file__).resolve().parent / '推进状态.json'


def check(stage):
    state = json.loads(STATE.read_text())
    flow = state['sequential_workflow']
    if state.get('goal_status') != 'active':
        raise ValueError('Formal controller goal state is not active')
    if flow.get('workflow_id') != 'FACTOR_RESEARCH_SEQUENTIAL_V2_20261201':
        raise ValueError('Latest sequential workflow is required')
    if flow.get('old_task_pause_barrier_passed') is not True:
        raise ValueError('Old task pause verification is incomplete')
    if flow.get('allow_cross_stage_execution') is not False:
        raise ValueError('Cross-stage execution must remain disabled')
    stages = flow['stages']
    if [row['step'] for row in stages] != list(range(1, 13)):
        raise ValueError('Complete ordered twelve-stage state is required')
    if stage != flow['current_stage'] or stages[stage - 1]['status'] != 'IN_PROGRESS':
        raise ValueError(f'Stage {stage} is locked; current stage is {flow["current_stage"]}')
    for previous in stages[:stage - 1]:
        if previous['status'] not in {'COMPLETE_REUSED', 'COMPLETE_ACCEPTED'}:
            raise ValueError(f'Previous stage {previous["step"]} is not complete')
        evidence = previous.get('evidence')
        if not evidence or not Path(evidence).is_file():
            raise ValueError(f'Previous stage {previous["step"]} lacks retained evidence')
    return {'decision': 'ALLOW_CURRENT_STAGE_ONLY', 'stage': stage,
            'name': stages[stage - 1]['name'], 'formal_state': str(STATE),
            'scope': 'Controller preflight only; no job started; no global Hook claim'}


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stage', type=int, choices=range(1, 13), required=True)
    args = parser.parse_args()
    try:
        print(json.dumps(check(args.stage), ensure_ascii=False))
    except (ValueError, KeyError, OSError) as error:
        print(json.dumps({'decision': 'DENY', 'stage': args.stage,
                          'reason': str(error)}, ensure_ascii=False))
        raise SystemExit(2)
