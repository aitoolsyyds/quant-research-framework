"""Adopt the frozen v55.1 reader in a new root with the remaining cache I/O cap."""
from hashlib import sha256
import json
from pathlib import Path
import sys
from types import ModuleType

H = Path(__file__).resolve().parent
N = H.parent
B55 = N/'B_PRICE265_open窄表物化_v55'
B551 = N/'B_PRICE265_open窄表恢复候选_v55_1'


def checked(path, expected, size=None):
    raw = path.read_bytes()
    if sha256(raw).hexdigest()!=expected or (size is not None and len(raw)!=size):
        raise ValueError(f'ADOPTED_RECOVERY_CONTROL_DRIFT:{path}')
    return raw


def members(base, pin):
    raw = checked(base/'delivery_manifest.json',pin)
    return {r['relative_path']: r for r in json.loads(raw)['files']}


def main():
    old = members(B55,'94cb1fd7287deb72ad58285779f1767aba51a4871318ab431068fffe2e15700e')
    candidate = members(B551,'72ea9c0131907342390eeb8dc2d27297685c6153f70921aa011469bf2707e8f5')
    failed = old['failure.json']
    failure = json.loads(checked(B55/'failure.json',failed['sha256'],failed['bytes']))
    consumed = failure['counters']
    prior_cache = consumed['cache_physical']
    if prior_cache != 6_131_734 or (consumed['source_footer'],consumed['source_body'],consumed['decoded_cache_keys'],
                                  consumed['decoded']) != (0,0,0,0):
        raise ValueError('UNEXPECTED_FIRST_ATTEMPT_ACTUAL_IO')
    pin = candidate['project_open.py']
    path = B551/'project_open.py'
    raw = checked(path,pin['sha256'],pin['bytes'])
    mod = ModuleType('_b55_2_adopted_frozen_reader')
    mod.__file__ = str(path)
    exec(compile(raw,str(path),'exec'),vars(mod))
    original_cap = mod.CAP['cache_physical']
    remaining = original_cap - prior_cache
    if remaining != 10_645_482 or mod.N != N or mod.H != B551:
        raise ValueError('UNEXPECTED_RECOVERY_DIR_OR_REMAINING_CAP')
    mod.H = H
    mod.CAP = dict(mod.CAP,cache_physical=remaining)
    if sys.argv[1:] == ['--check']:
        print(json.dumps(dict(status='PREFLIGHT_ONLY',candidate_sha256=pin['sha256'],
                              old_cache=prior_cache,new_cache_cap=remaining,real_body_reads=0)))
        return
    if sys.argv[1:]:
        raise ValueError('UNRECOGNIZED_ARGS')
    result = mod.main()
    cumulative = prior_cache + result['reads']['cache_physical']
    if cumulative > original_cap:
        raise ValueError('CACHE_CUMULATIVE_BOUND_DRIFT')
    print(json.dumps(dict(**result,cache_first_attempt_bytes=prior_cache,
                          cache_cumulative_bytes=cumulative,cache_cumulative_cap=original_cap),ensure_ascii=False))


if __name__=='__main__':
    main()
