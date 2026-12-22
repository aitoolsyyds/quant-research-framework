"""Verify the three preregistered no-history cases in the owned bucket 11 result."""
from collections import Counter
from datetime import datetime
import gzip
from hashlib import sha256
import io
import json
from pathlib import Path

from run import HERE, INDEX, SHA


def document(pin):
    path=Path(pin['path'])
    raw=path.read_bytes()
    assert len(raw)==pin['bytes'] and sha256(raw).hexdigest()==pin['sha256']
    return json.loads(raw)


def main():
    raw=INDEX.read_bytes()
    assert len(raw)==1649 and sha256(raw).hexdigest()==SHA
    releases=[document(x) for x in json.loads(raw)['releases']]
    assert [x['bucket'] for x in releases]==[10,11]
    scope=document(releases[1]['scope'])
    home=Path(releases[1]['scope']['path']).parent
    cases={(x['period_id'],x['native']):y['monthly_axis'][x['period_id']]
           for y in scope['years'].values() for x in y['early_no_history_cases']}
    assert set(cases)=={('201206',192203),('201410',193803),('202510',645579)}
    wanted={(period,n,source,'raw') for period,n in cases for source in scope['sources']}
    assert len(wanted)==183 and all(tuple(k) in {
        tuple(t) for t in scope['years'][k[0][:4]]['sample']} for k in wanted)
    ready=json.loads((home/'EXPECTED_READY.json').read_bytes())
    assert ready['status']=='EXPECTED_READY' and ready['scope']==releases[1]['scope']
    p=home/'expected_v1/expected_rows.jsonl.gz'
    e,=[x for x in ready['files'] if x['path']==str(p)]
    b=p.read_bytes()
    assert len(b)==e['bytes'] and sha256(b).hexdigest()==e['sha256']
    observed=set(); state=Counter();reasons=Counter()
    with gzip.GzipFile(fileobj=io.BytesIO(b)) as f:
        for line in f:
            row=json.loads(line); key=tuple(row['key'])
            if key not in wanted:
                continue
            assert key not in observed
            clock=cases[key[:2]]
            assert row['state']=='SOURCE_NULL' and row['raw_value'] is row['raw_float64_bits'] is None
            assert row['actual_available_at'] is row['actual_published_at'] is row['actual_qualification_published_at'] is None
            assert row['signal_available_at']==row['qualification_model_at']==clock['score_at']
            assert row['observation_endpoint']==clock['observation_endpoint']
            latest=row['latest_input_available_at']
            assert latest is None or datetime.fromisoformat(latest)<=datetime.fromisoformat(clock['score_at'])
            observed.add(key);state[row['state']]+=1;reasons[str(row['reason'])]+=1
    assert observed==wanted
    digest=sha256(json.dumps(sorted(observed),ensure_ascii=False,separators=(',',':')).encode()).hexdigest()
    result=dict(keys=len(observed),key_sha256=digest,states=state,reasons=reasons,
                input=e,original_prepared_opens=0,production_result_opens=0,effects=False)
    with (HERE/'no_history_readback.json').open('x') as f:
        json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
    print(json.dumps(result,ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
