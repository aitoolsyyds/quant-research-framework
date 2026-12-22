"""Build a non-PASS expectation candidate from a pinned sample projection.

Only the two existing independent AST interpreters evaluate math. Actual native
exit review and final original expected-ready adoption remain parent work.
"""
from hashlib import sha256
from pathlib import Path
import argparse
import json
import os

from oracle_adapter import evaluate, frozen_module, require
from materialize_samples import document, pin

HERE = Path(__file__).resolve().parent
FROZEN_ORACLE_HOME = HERE


def validate_projection(projection, ready, sample_plan, specs):
    require(projection['status'] == 'OTHER6_84_SAMPLE_PROJECTION_PRODUCED_AWAITING_NATIVE_REVIEW' and
            projection['origin'] == 'REAL' and projection['stage'] == 'calculation_correctness_only' and
            projection['efficacy_authorized'] is False and projection['production_results_opened'] is False and
            projection['formula_execution'] is False, 'EXACT_INDEPENDENT_REAL_PROJECTION')
    require(projection['plan'] == ready['first_bucket_plan'] and projection['samples'] == ready['sample_plan'] and
            projection['source_specs'] == ready['source_specs'], 'PROJECTION_SCOPE_AND_SOURCE_PINS')
    expected = {tuple(s['key']):s for s in sample_plan['samples']}
    got = {tuple(s['key']):s for s in projection['sample_rows']}
    require(len(got) == len(projection['sample_rows']) == len(expected) == 84 and got.keys() == expected.keys(),
            'EXACT_84_NO_RESULT_BASED_RESAMPLING')
    for key, sample in got.items():
        original = expected[key]
        require(sample['window_sessions'] == original['window_sessions'] and sample['fields'] == original['fields'],
                'SAMPLE_WINDOW_OR_FIELDS_DRIFT')
        require(key[2] in specs and str(key[1]) in projection['physical'], 'DECLARED_SOURCE_AND_PHYSICAL_NATIVE')
    return list(got.values())


def calculate(projection_ref, release_ref, output):
    ready = json.loads((HERE/'READY.json').read_bytes())
    sample_plan = document(ready['sample_plan'])
    source_specs = document(ready['source_specs'])
    specs = {r['source_id']:r for r in source_specs}
    declared = {r['source_id']:r for r in ready['sources']}
    projection = document(projection_ref)
    samples = validate_projection(projection,ready,sample_plan,specs)
    release = document(release_ref)
    require(release['status'] == 'RELEASED_OTHER6_84_INDEPENDENT_EXPECTATION' and
            release['stage'] == 'calculation_correctness_only' and release['efficacy_authorized'] is False and
            release['projection'] == projection_ref and release['samples'] == ready['sample_plan'], 'PARENT_ORACLE_RELEASE_REQUIRED')
    for name in ('calculate_expected.py','oracle_adapter.py','materialize_samples.py'):
        require(release['code'][name] == pin(FROZEN_ORACLE_HOME/name), 'RELEASED_LOCAL_ORACLE_CODE_PIN')
    require(output.resolve() == output and output.is_relative_to(HERE) and not output.exists(), 'NEW_OWNED_EXPECTATION_OUTPUT')
    modules = {}
    rows = []
    for sample in samples:
        sid = sample['key'][2]
        ref = declared[sid]['independent_oracle']
        if ref['path'] not in modules:
            modules[ref['path']] = frozen_module(ref,'_other6_independent_' + ref['sha256'])
        row = evaluate(specs[sid],modules[ref['path']],sample,
                       projection['physical'][str(sample['key'][1])],projection['calendar'])
        row.update(source_version=specs[sid]['source_version'],project_version=specs[sid]['binding']['project_version'])
        rows.append(row)
    plan = document(ready['first_bucket_plan'])
    candidate = dict(status='OTHER6_84_EXPECTATION_CANDIDATE_AWAITING_NATIVE_EXIT_AND_PARENT_REVIEW',
        origin='REAL', stage='calculation_correctness_only',efficacy_authorized=False,
        plan=ready['first_bucket_plan'],scope=plan['scope'],values=rows,samples=ready['sample_plan'],
        input_projection=projection_ref,release=release_ref,tolerance={'abs':1e-12,'rel':1e-12},
        source_specs=ready['source_specs'],source_versions={sid:spec['source_version'] for sid,spec in specs.items()},
        finite_count=sum(r['state']=='FINITE' for r in rows),sample_count=84,
        production_results_opened=False,production_operators_imported=False,
        all_keys_independent_arithmetic=False,pid=os.getpid(),effects=False,
        limitations=['Candidate is not original OTHER39_DAILY6_INDEPENDENT_EXPECTED_READY and must not be submitted to production.',
                    'Parent must observe bounded native projection and oracle exits, review dependencies/states, then adopt exact candidate.',
                    '84 fixed samples do not guarantee finite arithmetic coverage; no replacement after observing outputs.'])
    raw=(json.dumps(candidate,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()
    require(len(raw)<=64*2**20,'EXPECTED_CANDIDATE_OUTPUT_CAP')
    with output.open('xb') as stream:stream.write(raw)
    return pin(output)


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('projection',type=Path);parser.add_argument('projection_sha256')
    parser.add_argument('release',type=Path);parser.add_argument('release_sha256');parser.add_argument('output',type=Path)
    args=parser.parse_args()
    projection,release=pin(args.projection),pin(args.release)
    require(projection['sha256']==args.projection_sha256 and release['sha256']==args.release_sha256,'EXACT_PROJECTION_AND_RELEASE_DIGESTS')
    print(json.dumps(calculate(projection,release,args.output)))


if __name__=='__main__':main()
