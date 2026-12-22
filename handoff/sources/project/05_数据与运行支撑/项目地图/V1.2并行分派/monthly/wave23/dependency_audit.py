"""Audit the two frozen computation input closures without reopening market payloads."""
import json
from pathlib import Path
import sys

HERE = Path(__file__).resolve().parent
W22 = HERE.parent/'wave22'
LANES = HERE.parents[1]
sys.path.insert(0,str(HERE.parent/'wave17'))
from pair_parent import PY,checked,need,pin,read,seal

BASE = '6751cf20878c839b8241ba40b6cdebd64d3a073a495f6899c43fcaaf00fc4cd3'
TECH = LANES/'technical/wave9'
FISCAL = LANES/'fiscal/wave13'
PAYLOAD = {'.parquet','.npz','.zip','.gz','.csv','.arrow','.feather'}


def nested_refs(x):
    if isinstance(x,dict):
        if {'path','sha256','bytes'}<=x.keys():
            yield {k:x[k] for k in ('path','sha256','bytes')}
        else:
            for y in x.values():
                yield from nested_refs(y)
    elif isinstance(x,list):
        for y in x:
            yield from nested_refs(y)


def validate_paths(groups):
    final = {}
    for label, refs in groups.items():
        roots = {}
        for ref in refs:
            p = Path(ref['path'])
            need(p.is_absolute() and (p.resolve()==p or p==PY) and p.is_file() and p.stat().st_size==ref['bytes'],
                 'EXACT_INPUT_PATH_OR_LENGTH '+str(p))
            need(not p.is_relative_to(TECH) and not p.is_relative_to(FISCAL) and '2010_03_192707' not in p.parts,
                 'SCHEDULING_PREDECESSOR_RESULT_FOUND_IN_COMPUTE_INPUTS '+str(p))
            if p==PY:
                need(pin(PY,executable=True)==ref,'PINNED_INTERPRETER_DRIFT')
            elif p.suffix not in PAYLOAD:
                checked(ref)
            prior = final.setdefault(str(p),ref)
            need(prior==ref,'INPUT_ROLE_HAS_CONFLICTING_PINS '+str(p))
            roots[str(p)] = ref
        yield label,list(roots.values())


def main():
    base = pin(W22/'RELEASE.json')
    need(base['sha256']==BASE,'EXACT_WAVE22_RELEASE_REQUIRED')
    package = read(checked(base))
    contract = read(checked(package['files']['contract']))
    m,d = contract['month'],contract['daily']
    node,year = (read(checked(m[k])) for k in ('node','year_readset'))
    annual = read(checked(node['execution_scope']))
    part = annual['annual'][m['scope']]
    monthly_groups = dict(task_inputs=node['task']['inputs'], original_code=node['code_pins'],
                         exact_annual_bindings=list(nested_refs(part)), annual_code=list(nested_refs(annual['code'])),
                         production_cache=year['prepared_payloads'], B_inputs=year['B_payloads'], calendar_references=year['public_references'],
                         exact_manifest=[year[k] for k in ('A97_scope','prepared_input_manifest','frozen_B_expected')])
    daily = read(checked(d['staging']))
    desc = read(checked(d['source']))['next_preflight']
    original = read(checked(desc['native_plan']['config']))
    bind = read(checked(d['formal_binding_source']))
    only, = original['tasks']
    daily_groups = dict(frozen_inputs=daily['input_refs'], exact_registry_inputs=daily['exact_inputs'],
                        compiled_task_inputs=only['inputs'], production_cache=daily['cache'],
                        original_compiler=[daily[k] for k in ('original_prepare_source','recovery_source','launcher')])
    need((m['scope'],node['task']['id'],year['scope'])==('month61.43.2014',)*3 and m['identity']==node['identity']
         and (d['scope'],only['id'],daily['scope'])==('other39-daily6.54.2023',)*3
         and len(year['prepared_payloads'])==len(daily['cache'])==12 and len(daily['input_refs'])==31
         and len(year['prepared_frames'])==444 and d['frames']==1476 and daily['exact_inputs']==only['inputs']
         and bind['daily']['launcher']==d['launcher'] and bind['installed']==contract['installed']
         and (m['keys'],m['samples'],d['keys'],d['samples'])==(23851,1464,66312,72), 'FROZEN_PAIR_BOUNDARY_DRIFT')
    need(all('bucket_43_input_v1' in x['path'] for x in year['prepared_payloads'])
         and all('bucket_54_input_v1' in x['path'] for x in daily['cache']), 'DIFFERENT_CACHE_OWNERS_REQUIRED')
    groups = {'month':dict(validate_paths(monthly_groups)),'daily':dict(validate_paths(daily_groups))}
    audit = {'status':'NO_COMPUTATIONAL_DEPENDENCY_ON_192707_OR_FISCAL_201804_201805_RESULTS_IN_FROZEN_PAIR',
             'base_release':base,'bound_contract':package['files']['contract'],'inputs':groups,
             'unique_pins_by_branch':{role:len({r['path'] for refs in g.values() for r in refs}) for role,g in groups.items()},
             'shared_components_note':'Daily uses pinned 2023 eligibility and common adapter code. Monthly and daily consume separate bucket OHLCV caches. The new technical 2010/03/192707 result tree and fiscal result tree are outside both computation closures.',
             'predecessor_metadata_excluded_from_computation':{'technical':daily['preceding_technical_scope'],'fiscal':'fiscal162.201804.201805'},
             'metadata_hashed_or_length_checked':True,'binary_payload_opened':False,'production_started':False}
    print(json.dumps(seal(HERE/'DEPENDENCY_AUDIT.json',audit),ensure_ascii=False))


if __name__=='__main__':
    main()
