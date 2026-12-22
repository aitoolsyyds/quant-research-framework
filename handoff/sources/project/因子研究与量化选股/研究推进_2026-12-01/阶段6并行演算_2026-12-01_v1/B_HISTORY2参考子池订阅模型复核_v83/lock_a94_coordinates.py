"""Verify and lock A94's predeclared dates and security IDs without opening a numeric input."""
from datetime import datetime,timedelta
from hashlib import sha256
import json
from pathlib import Path

OUT = Path(__file__).resolve().parent
NUM = OUT.parent
A94 = NUM/'A_MONTH61桶00余13年计划与事前抽样_v94'
D75 = NUM/'D_其余63桶价量共享缓存准备_v74/bucket_00_input_v1'
USED = {}


def body(path, hs, size=None):
    if path not in USED:
        raw = path.read_bytes()
        USED[path] = (raw,dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest()))
    raw,pin = USED[path]
    assert hs==pin['sha256'] and (size is None or size==pin['bytes'])
    return json.loads(raw)


def pinned(ref):
    return body(Path(ref['path']),ref['sha256'],ref['bytes'])


def wire(x):
    return json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False).encode()


def main():
    ready=body(A94/'PLAN_READY.json','2ce8ed30c17f5f52ae16f288ea0a9b7d996d540c9a5f68d693acef6ebb260b8c')
    manifest=pinned(ready['manifest']); plan=pinned(ready['plan']); select=pinned(ready['prespecified_sample'])
    d75=body(D75/'native_index.json','9b3b8ab5eb04ccd87a8d4e13f8e39316032f44d535d10ff0b03f5a6b098bdc1e')
    assert ready['status']=='A94_PLAN_READY_NO_ACTUAL_EXECUTION_RELEASE' and plan['zero_cache_payload_reads'] is True
    allowed={r.get('path',str(A94/r.get('relative_path',''))):r for r in manifest['files']}
    sets={};early=[];all_sample=set()
    for row in plan['years']:
        yr=row['year']; s=select['years'][str(yr)]; pin=row['exact_plan']
        assert pin['path'] in allowed and all(allowed[pin['path']][k]==pin[k] for k in ('sha256','bytes'))
        p=pinned(pin); axis=p['exact_scope']; src=axis['source_ids']; m=axis['membership']
        assert axis['bucket']==0 and axis['year']==yr and src==select['source_ids'] and len(src)==61
        keys=[(mth,n,source,'raw') for mth in sorted(m) for n in m[mth] for source in src]
        assert len(keys)==len(set(keys))==row['expected_keys']==s['full_keys']
        assert sha256(wire(keys)).hexdigest()==row['key_sha256']==s['full_key_sha256']
        picked=[]; stress_ids=set(); dates=[]
        for mth,ids in m.items():
            proof=s['picks'][mth];clock=axis['scheduled_clocks'][mth]
            assert len(ids)==len(set(ids)) and ids==sorted(ids) and all(n%64==0 for n in ids)
            assert proof['observation_endpoint']==clock['observation_endpoint'] and proof['score_at']==clock['signal_available_at']
            assert datetime.fromisoformat(clock['signal_available_at'])==datetime.fromisoformat(clock['observation_ready_at'])+timedelta(seconds=1)
            control=proof['control']['native']; stress=proof['stress']
            assert control==min(ids) and stress is not None and stress['native'] not in stress_ids|{control}
            stress_ids.add(stress['native'])
            selected={control,stress['native'],*(q['native'] for q in proof['additional'])}
            assert selected<=set(ids)
            absent={n for n in ids if not any(w['day_start']<=proof['observation_endpoint'] for w in
                        d75['observations'].get(str(n),{'windows':[]})['windows'])}
            assert absent<=selected
            early.extend((mth,n) for n in sorted(absent))
            picked.extend((mth,n,source,'raw') for n in sorted(selected) for source in src)
            dates.append(dict(period=mth,control=control,stress=stress['native'],
                              extra=sorted(selected-{control,stress['native']}),endpoint=proof['observation_endpoint']))
        assert [list(k) for k in sorted(picked)]==s['sample']
        assert len(picked)==1464 and all_sample.isdisjoint(picked)
        sample_sha=sha256(wire(sorted(picked))).hexdigest()
        assert sample_sha==s['sample_keys_sha256']==row['independent_sample_key_sha256']
        all_sample.update(picked)
        sets[yr]=dict(full=len(keys),full_sha=row['key_sha256'],sample=len(picked),sample_sha=sample_sha,coordinates=dates)
    assert sorted(sets)==[y for y in range(2010,2026) if y not in (2010,2015,2025)]
    assert sum(y['full'] for y in sets.values())==392596 and len(all_sample)==19032
    assert sorted(early)==[('201709',121792)]
    output=dict(status='FROZEN_BUCKET00_REMAINING_YEAR_COORDINATES_METADATA_ONLY',years=sets,full_keys=392596,
                sample_keys=19032,confirmed_no_historical_observation=early,raw_source_opens=0,cache_body_opens=0,
                production_result_opens=0,numeric_oracle_runs=0,transition_labels='inherited from predeclared A94 calendar recipe',
                total_metadata_bytes=sum(p['bytes'] for _,p in USED.values()),metadata_pins=[p for _,p in USED.values()])
    result=OUT/'bucket00_coordinate_lock.json'
    with result.open('xb') as f:f.write(wire(output)+b'\n')
    print('A94 coordinate lock',len(sets),len(all_sample),sorted(early),sha256(result.read_bytes()).hexdigest())


if __name__=='__main__':
    main()
