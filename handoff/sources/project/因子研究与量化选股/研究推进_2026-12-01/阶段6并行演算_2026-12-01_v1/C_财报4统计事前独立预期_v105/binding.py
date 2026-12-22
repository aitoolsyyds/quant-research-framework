"""Pinned public scope and one-open sample access."""
import hashlib
import json
from pathlib import Path

HERE=Path(__file__).resolve().parent
AUTH=HERE.parents[2]/'中控/新中控接手_2026-12-01/C105财报4统计72键独立预期准备放行_v1.json'
AUTH_SHA='c2e7b7a97fa41442d331ee3d40a969f7ee80ceaa8421fd6db84b6e29c5003738'
CONTROLS=('producer_public_manifest','execution_plan','source_specs','sample')

def sha(data):
    return hashlib.sha256(data).hexdigest()

def descriptor(path):
    p=Path(path).resolve()
    data=p.read_bytes()
    return dict(path=str(p),bytes=len(data),sha256=sha(data))

def read_pinned(pin):
    path=Path(pin['path'])
    assert path.resolve()==path
    with path.open('rb') as handle:
        buf=handle.read()
    assert len(buf)==pin['bytes'] and sha(buf)==pin['sha256'],('FILE_PIN_DRIFT',path)
    return buf

def scope():
    raw=AUTH.read_bytes()
    assert sha(raw)==AUTH_SHA
    auth=json.loads(raw)
    assert Path(auth['output_directory'])==HERE and auth['effects'] is False
    manifest,plan,spec,sample=(json.loads(read_pinned(auth[key])) for key in CONTROLS)
    interface=plan['independent_sample_interface']
    rowpins=[interface[key] for key in ('rows','reference','checkpoint')]
    assert rowpins==auth['local_input_pins'] and sum(x['bytes'] for x in rowpins[:2])==1398957==auth['local_sample_bytes']
    assert all(auth[k]==0 for k in ('original709_prepared_reopens','original_table_or_zip_reads','producer_answer_reads'))
    assert all(Path(x['path']).parent.name=='actual_prepared' and Path(x['path']).parent.parent.name==
               'C_财报47余额增长事前独立预期_v102' for x in rowpins)
    ids=[card['source_id'] for card in spec['sources']]
    assert len(set(ids))==len(ids)==4 and ids==plan['sources']==sample['sources']
    assert sorted(sample['native_ids'])==sorted(interface['native_ids']) and len(set(interface['native_ids']))==18
    assert interface['potential_D99_oracle_keys']==72 and sample['period']==plan['period']=='202012'
    assert sample['decision_at']==plan['decision_at']=='2021-01-04T21:00:01+00:00'
    assert sample['keys']==72 and len(set(plan['numeric_fields']))==5
    assert set(plan['numeric_fields'])<=set(interface['available_fields'])
    assert [card['count_strictly_above'] for card in spec['sources']]==[60,60,45,36]
    assert [card['ddof'] for card in spec['sources']]==[None,None,1,1]
    return auth,manifest,plan,spec,sample,interface
