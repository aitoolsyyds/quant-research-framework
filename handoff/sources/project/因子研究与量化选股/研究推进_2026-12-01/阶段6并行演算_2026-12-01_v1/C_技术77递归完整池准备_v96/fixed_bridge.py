"""Reuse B56's prepared native engine without changing seed dates or mathematics."""
from collections import defaultdict
from copy import deepcopy
from datetime import date, datetime

PROFILE='C96_RECURSIVE77_REGISTERED_B57_FIXED_SEEDS_V1'

def calculate(api, native, windows, observed, opens, provenance, schedule, sources):
    """One shared verified physical observation map, one prepared view per seed.

    windows supplies the complete logical session grids keyed by the exact
    registered seed. File verification and authorization belong to the caller.
    """
    if not sources or len(set(sources))!=len(sources) or not set(sources)<=api.engine.seeds.keys():
        raise ValueError('RECURSIVE_EXACT_SOURCE_IDS')
    if api.origin!=provenance['origin'] or schedule['output_ids']!=[f'SHARADAR:{native}']:
        raise ValueError('RECURSIVE_NATIVE_ORIGIN_OR_SCOPE')
    stop=schedule['observation_endpoint']
    if schedule['period_id']!=stop or any(k.isoformat()>stop for k in observed):
        raise ValueError('RECURSIVE_FUTURE_OBSERVATION')
    group=defaultdict(list)
    for sid in sources:
        group[api.engine.seeds[sid]].append(sid)
    if set(windows)!=set(group):
        raise ValueError('RECURSIVE_REGISTERED_SEED_GROUPS')
    out={}
    # Own no state beyond this native; retain all reusable state within it.
    with api.mod.LOCK:
        try:
            for seed, batch in group.items():
                calendar=windows[seed]
                if not calendar or calendar[0]['date']!=seed or calendar[-1]['date']!=stop:
                    raise ValueError('RECURSIVE_EXACT_PREFIX_BOUNDARY')
                if datetime.fromisoformat(schedule['signal_at'])<datetime.fromisoformat(calendar[-1]['ready_at']):
                    raise ValueError('RECURSIVE_QUOTE_NOT_AVAILABLE')
                start=date.fromisoformat(seed)
                scoped={d:r for d,r in observed.items() if d>=start}
                scoped_opens={k:v for k,v in opens.items() if k[1]>=start}
                p=api.prepare(native,calendar,scoped,scoped_opens,provenance=provenance)
                scope=api.engine.bind(p,[schedule],batch)
                for row in api.engine.calculate(p,scope):
                    sid=row['source_id']
                    if (row['origin']!=api.origin or row['seed_identity']['seed_date']!=seed
                            or row['security_id']!=schedule['output_ids'][0]
                            or (sid,row['component_id']) in out):
                        raise ValueError('RECURSIVE_OUTPUT_IDENTITY')
                    row=dict(row,certificate=deepcopy(row.get('certificate')),
                             history_profile=PROFILE,native_security_id=native,actual_published_at=None,
                             actual_available_at=None,archive_left_censor_is_not_ipo=True)
                    out[sid,row['component_id']]=row
        finally:
            api.engine.runtime.ht_cache.clear()
            api.engine.runtime.cert_cache.clear()
    keys=[(sid,part) for sid in sources for part in api.engine.catalog[sid]['components']]
    if set(keys)!=out.keys():
        raise ValueError('RECURSIVE_COMPONENT_SCOPE')
    return [out[k] for k in keys]
