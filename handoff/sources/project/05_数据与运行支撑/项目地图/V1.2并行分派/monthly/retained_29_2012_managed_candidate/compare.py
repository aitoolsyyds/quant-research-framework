"""Original B108/B72 whole-year audit with exact owner routing by microbatch."""
from collections import Counter
import json
from pathlib import Path
from types import SimpleNamespace

import basis as B

R, need = B.R, B.need


def exact_claim(tag, entry, basis):
    result = R.checked(entry['result'])
    commit = result['commit']
    root = Path(entry['result']['path']).parent / 'new_output'
    need(result['status'] == 'ORIGINAL_A92_MISSING_BLOCK_COMPUTED_CANDIDATE_ONLY'
         and result['tag'] == tag and result['scope'] == basis['scope'] and result['pid'] == entry['pid']
         and result['source_plan'] == basis['case']['plan'] and result['raw_quote_opens'] == result['formal_credit'] == 0
         and result['old_calculation_identity'] == basis['original_output_calculation_identity']
         and result['new_keys'] == basis['missing_parts'][tag]['keys']
         and result['input_groups'] == len(basis['missing_parts'][tag]['windows'])
         and Path(commit['path']) == root/'baseline'/tag/'commit.json', 'ACTUAL_NEW_A92_CLAIM_DRIFT:' + tag)
    B.verify(commit)
    return root, commit


def compare(attempt, successes):
    B.audit('B')
    item = B.report()
    R.ALLOW_BODY.update(Path(ref['path']) for ref in R.checked(item['original_B_ready'])['files'])
    originals, parts = B.resolved(item)
    _, controls, first, _, _, policy, choose, job, plan, prepared, _ = originals
    case = item['case']
    retained = case['parts']
    calculated = {tag: exact_claim(tag, successes[tag], item) for tag in B.TAGS}
    need(set(successes) == set(calculated) == set(parts) - set(retained)
         and len({root for root, _ in calculated.values()}) == len(calculated), 'TOTAL_EXCLUSIVE_REAL_PART_OWNERS')
    R.HERE = B.HERE
    original = B.Original.MIXED
    owners = {'retained': (B.Original.OUT, retained, case['wire_verified_files'])}
    owners.update({tag: (root, {tag: ref}, None) for tag, (root, ref) in calculated.items()})
    inventory = {who: original.inventory(root, refs, authorized)
                 for who, (root, refs, authorized) in owners.items()}
    commits = {tag: value for rows, _, _ in inventory.values() for tag, value in rows.items()}
    identity = item['original_output_calculation_identity']
    need(set(commits) == set(parts) and {c['identity'] for c in commits.values()} == {identity}
         and all((c['keys'], c['key_sha256']) == (parts[tag]['keys'], parts[tag]['expected_canonical_key_sha256'])
                 for tag, c in commits.items()), 'UNCHANGED_WHOLE_YEAR_A92_KEY_AXIS')
    sidecars = {}
    for _, _, coords in inventory.values():
        for native, ref in coords.items():
            evidence = (ref['bytes'], ref['sha256'])
            need(sidecars.setdefault(native, evidence) == evidence, 'NATIVE_COORDINATE_BYTES_DISAGREE')
    original_check = policy['code']['check']
    check = controls.module('_29_original_B_entry', Path(original_check['path']), original_check)
    old_refusal = R.switched_failure(lambda: check.inspect_product(check.Controls(), B.Original.OUT, plan,
                                    list(retained.values()), identity, {}), 'FULL_COMMITTED_PART_SET')
    first.ORACLE_HOME = Path(choose['oracle_scope']['path']).parent
    first.PROOF_STATUS = 'OWNED_EXACT_B101_ORDINARY_BUCKET_CALCULATION_CHECK_ONLY'
    kernel = check.load_source('_29_original_B108', check.B108, check.B108_SHA)
    context, clocks = first.owned_context(check, original_check)(check.Controls(), kernel, plan, job, prepared, choose)
    _, validator = kernel.engine_for(context)
    cross, axis, control_bytes = validator.load_b72()
    control = axis.Control()
    geometry = cross.prepared_geometry(control)
    modules = cross.bootstrap(control)
    comparator, base, b66, core, _, public_models = modules
    cross.pa.set_cpu_count(2)
    cross.pa.set_io_thread_count(2)
    budget = comparator.OutputReadBudget(validator.CAPS['encoded'], validator.CAPS['arrow'], R.CAP, R.peak)
    profile = context['annual']['profile']
    profile['full'] = set(axis.key_array(profile['membership'], plan['exact_scope']['source_ids']))
    expected_refs = [context['refs'][x] for x in ('verified_input_v1/sample_prefix.parquet',
                     'expected_v1/expected_rows.jsonl.gz', 'expected_v1/dependency_nodes.jsonl.gz')]
    R.ALLOW_BODY.update(Path(ref['path']) for ref in [*expected_refs, *clocks.values()])
    contracts, receipt, expected, dependencies, index = validator.load_expectations(
        control, budget, context['refs'], {str(B.Original.YEAR): profile}, core)

    def get(path, ref, role='control'):
        if role == 'public':
            need(clocks[path.name] == ref, 'FROZEN_PUBLIC_CLOCK_REF')
            return budget.get(path, ref, 'current_payload')
        return control.get(path, ref)

    models = public_models(SimpleNamespace(get=get), receipt)
    need(all(models[0][a['observation_endpoint']].isoformat() == a['baseline_B53_at']
             for a in profile['axes'].values()), 'ORIGINAL_PUBLIC_CLOCKS_CHANGED')
    branches = {who: cross.ScopedBranch(root, identity, list(inventory[who][1].values()),
                list(refs.values()), budget, len(refs)) for who, (root, refs, _) in owners.items()}
    assignment = {**dict.fromkeys(retained, 'retained'), **{tag: tag for tag in calculated}}
    owned = original.MixedReader(identity, branches, assignment)
    decode, original_clock = comparator.decode_bound, base.LeafClock
    decisions, duplicate_coordinates = {}, Counter()

    def decode_original(owners, profile_name, half, node, keys, b66_, codec, geometry_, buffers):
        tag = f"{half}_{node['sequence']:02d}"
        who = owners.ownership[tag]
        branch = owners.branches[who]
        commit, rows = decode(branch, profile_name, half, node, keys, b66_, codec, geometry_, buffers)
        need(tag not in decisions and commits[tag] == commit, 'ORIGINAL_B_EXCLUSIVE_PHYSICAL_OWNER')
        decisions[tag] = {'owner': str(branch.root), 'category': 'retained' if who == 'retained' else 'recovered',
                          'keys': commit['keys'], 'fixed_sample_keys': len(keys & profile['sample'])}
        return commit, rows

    class Coordinates(original_clock):
        def __init__(self, *args):
            super().__init__(*args)
            self.seen = {}

        def add(self, rows, native, cap):
            if native in self.seen:
                need(self.seen[native] == (cap, rows), 'SAME_NATIVE_COORDINATE_ROWS_OR_CAP_DRIFT')
                duplicate_coordinates[native] += 1
                return
            super().add(rows, native, cap)
            self.seen[native] = cap, rows

    comparator.decode_bound, base.LeafClock = decode_original, Coordinates
    build = {'commit_schema_version': 'A80_BUCKET_YEAR_MICROBATCH_CHECKPOINT_V1',
             'commit_verifier_sha256': policy['code']['guard']['sha256'],
             'checkpoint_launcher_sha256': policy['code']['launcher']['sha256'],
             'checkpoint_runtime_config_sha256': policy['code']['runtime']['sha256']}
    yearly = cross.audit_batch(B.Original.YEAR, plan, owned, models, geometry, contracts,
                              expected, dependencies, index, modules, build, profile)
    all_members = [ref for _, members, _ in inventory.values() for ref in members.values()]
    all_commits = [ref for _, refs, _ in owners.values() for ref in refs.values()]
    expect_events = {p['path']: p | {'opens': 1, 'role': role} for role, refs in (
        ('current_payload', [*all_members, *clocks.values(), *expected_refs]), ('control', all_commits)) for p in refs}
    need(len(expect_events) == len(budget.events) and expect_events == {e['path']: e for e in budget.events},
         'EXACT_ORIGINAL_B_SAVED_READSET_ONCE')
    coords_repetitions = Counter(native for _, _, coords in inventory.values() for native in coords)
    mapping = R.doc(B.SAMPLE_MAP)['parts']
    need(yearly['full_keys'] == 23424 and yearly['numerical_keys'] == 1464 and len(yearly['part_receipts']) == 14
         and set(decisions) == set(parts) and len(expected) == 1464
         and all(decisions[t]['fixed_sample_keys'] == mapping[t]['B_sample_keys'] for t in decisions)
         and duplicate_coordinates == Counter({n: c-1 for n, c in coords_repetitions.items() if c > 1})
         and yearly['all_states'] == dict(sum((Counter(c['states']) for c in commits.values()), Counter())),
         'FULL_ORIGINAL_FIXED_B_COVERAGE_OR_STATE_TOTAL')
    differences = yearly['structural_differences'] or yearly['independent_sample_differences']
    result = {'status': 'ORIGINAL_B_29_2012_WHOLE_YEAR_DIFFERENCES_PRESERVED' if differences else
              'ORIGINAL_B_29_2012_WHOLE_YEAR_PASSED_MULTI_OWNER_CANDIDATE_ONLY', 'scope': B.Original.SCOPE,
              'whole_year': yearly, 'old_single_owner_refusal': old_refusal,
              'old_real_terminal': item['ownership']['real_original_A_exit'], 'exact_owner_by_part': decisions,
              'new_A_actual_waits': {tag: result['wait'] for tag, result in successes.items()},
              'structure': {'retained': 3660, 'recovered': 19764, 'total': 23424},
              'fixed_samples': {'retained': 610, 'recovered': 854, 'total': 1464},
              'old_terminals_altered': False, 'formal_credit': 0, 'official_B_receipt': False,
              'read_events': budget.events, 'B_control_bytes': control_bytes, 'tolerance': kernel.TOLERANCE}
    R.record(attempt/'RESULT.json', result)
    need(not differences, 'ORIGINAL_B_STRICT_DIFFERENCES_PRESERVED_IN_RESULT')
    print(json.dumps({'status': result['status'], 'structure': 23424, 'samples': 1464, 'formal_credit': 0}))
