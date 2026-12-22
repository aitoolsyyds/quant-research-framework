from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import gzip,json,math,os

import checkpoint

P=Path(__file__).resolve().parent
N=P.parent
r=P/'run1'
result=json.loads((r/'result.json').read_bytes())
manifest=json.loads((r/'window_manifest.json').read_bytes())
observed=checkpoint.verify((r/'window.parquet').read_bytes(),manifest)
scope=Path(manifest['binding']['scope']['path']).read_bytes()
assert sha256(scope).hexdigest()==manifest['binding']['scope']['sha256']
plan=json.loads(scope)
routes={x['source_id']:x for x in plan['sources']}
states=Counter()
leaves=Counter()
kind=Counter()
nulls=[]
key_sha=sha256()
sma_leaf_checks=0
p0=result['phase0']
oracle=Path(p0['path']).read_bytes()
assert (len(oracle),sha256(oracle).hexdigest())==(p0['bytes'],p0['sha256'])
refs={v['native']:v['refs'][0]['cells'] for v in json.loads(oracle)['refs']}
for pin in result['output_parts']:
    b=Path(pin['path']).read_bytes()
    assert (len(b),sha256(b).hexdigest())==(pin['bytes'],pin['sha256'])
    native=pin['native']
    scope_rows=observed[native]
    permitted={tuple(row[k] for k in ('original_row_group','original_row_offset','source_row_id'))
               for row in scope_rows}
    records=[json.loads(x) for x in gzip.decompress(b).splitlines()]
    assert len(records)==pin['keys']==209
    for row in records:
        route=routes[row['source_id']]
        component=row['component_id']
        assert row['route_id']==route['route_id'] and row['source_version']==route['source_version']
        assert row['project_version']==route['project_version'] and row['parameters']==route['parameters']
        assert row['origin']=='REAL' and row['security_id']==f'SHARADAR:{native}'
        assert row['period_id']==row['observation_endpoint']==manifest['binding']['day']
        assert row['signal_available_at']==manifest['binding']['score'] and row['score'] is None
        assert row['actual_available_at'] is None and row['actual_published_at'] is None
        if row['latest_input_available_at'] is not None:
            assert datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(row['signal_available_at'])
        schema=route['raw_kind']
        declared=schema[component] if isinstance(schema,dict) else schema
        assert row['scalar_kind']==('float64' if declared=='float' else declared)
        if row['status']=='FINITE':
            assert math.isfinite(row['raw']) and type(row['raw']) is (float if row['scalar_kind']=='float64' else int)
        else:
            assert row['raw'] is None and row['reason_codes']
            nulls.append(dict(native=native,source_id=row['source_id'],status=row['status'],reasons=row['reason_codes']))
        locs=[]
        for loc in row['dependency_locators']:
            assert isinstance(loc,str) and loc.startswith('B54_REAL:')
            chunks=loc.split(':')
            leaves[chunks[1]]+=1
            if chunks[1]=='P':
                q=tuple(map(int,chunks[2:5]))
                assert q in permitted
                locs.append(q)
        if row['source_id']=='TALIB::SMA':
            assert locs==[tuple(x['locator'][1:]) for x in refs[native]]
            sma_leaf_checks+=len(locs)
        key=[row['source_id'],row['period_id'],row['security_id'],component]
        key_sha.update(json.dumps(key,ensure_ascii=False,separators=(',',':')).encode()+b'\n')
        states[row['status']]+=1
        kind[row['scalar_kind']]+=1
assert len(result['output_parts'])==40 and sum(states.values())==8360
assert key_sha.hexdigest()==plan['cache_buckets'][0]['expected_key_sha256']==result['key_sha256']
assert dict(states)==result['states'] and sma_leaf_checks==1200
summary=dict(status='C94_OWN_OUTPUT_AND_OWN_CHECKPOINT_RECONCILED',pid=os.getpid(),
    complete_keys=sum(states.values()),key_sha256=key_sha.hexdigest(),states=states,types=kind,
    output_gzip_bytes=sum(x['bytes'] for x in result['output_parts']),nulls=nulls,leaf_locators=leaves,
    sma_reference_leaf_positions=sma_leaf_checks,window_rows=sum(map(len,observed.values())),
    real_cache_parent_opens=0,original_source_opens=0,only_own_output_and_checkpoint=True)
with (P/'readback.json').open('x') as out:json.dump(summary,out,ensure_ascii=False,indent=2);out.write('\n')
print(summary)
