"""Replay the observed branch on synthetic data and inspect only the exact B75 sample."""
from collections import Counter
from hashlib import sha256
from io import BytesIO
from pathlib import Path
import gzip
import json
import os
import re

import pyarrow as pa

from thinrunner import (A69, A89_BINDINGS, CALC_ART, HERE, Inputs, PreparedCache, concrete_target, frozen_context,
                        module, persist, save, canonical)
import artificial_fixture


def pinned(path,expected):
    raw=path.read_bytes()
    assert sha256(raw).hexdigest()==expected
    return raw


def exact_B75_sample():
    b75=HERE.parent/'B_桶08余13年独立预期_v75'
    ready=pinned(b75/'EXPECTED_READY.json','8d6aae4c046bfa161748cc2a3bee89df5414070f1169daa6759430a4daaf177b')
    ready=json.loads(ready)
    m={r['relative_path']:r for r in ready['files']}
    scope=json.loads(pinned(b75/'prespecified_scope.json',m['prespecified_scope.json']['sha256']))
    april=scope['years']['2013']['picks']['201304']
    assert april['observation_endpoint']=='2013-04-30'
    assert next(x for x in april['additional'] if x['native']==165896)['endpoint_evidence']=='OUTSIDE_ALL_OBSERVED_WINDOWS'
    ref=m['expected_v1/expected_rows.jsonl.gz']
    enc=pinned(b75/ref['relative_path'],ref['sha256'])
    assert len(enc)==ref['bytes']
    selected=[]
    prefix=re.compile(rb'"key"\s*:\s*\[\s*"201304"\s*,\s*165896\s*,')
    with gzip.GzipFile(fileobj=BytesIO(enc)) as data:
        for line in data:
            if prefix.search(line):
                row=json.loads(line)
                assert row['key'][:2]==['201304',165896]
                selected.append(row)
    assert len(selected)==61
    return selected,ref['bytes']


def check_engines():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    old_rx=Inputs()
    new_rx=Inputs()
    _,carrier,projection,_,_,schema=frozen_context(new_rx)
    old=old_rx.import_member('_a89_old_engine',A69,'supply.py').Engine(old_rx,CALC_ART)
    supply_file=Path(A89_BINDINGS['supply_a89.py']['path'])
    new=module('_a89_fixed_engine',supply_file,new_rx.read(supply_file,A89_BINDINGS['supply_a89.py'])).Engine(
        new_rx,CALC_ART,A89_BINDINGS['scoped_a89.py'])
    root=HERE/'run_artificial_no_history_v1'
    root.mkdir()
    plan,cache,sessions,refs,geo,ns,parent=artificial_fixture.packet(
        root,new_rx,carrier,projection,schema,new,PreparedCache,8,2013,save,persist)
    scope=plan['exact_scope']
    n=scope['native_ids'][0]
    target=concrete_target(scope,n,'201304')
    identity='a'*64
    try:
        native=cache.native(n,scope['scheduled_clocks']['201312']['observation_endpoint'])
        empty=native.slice(0,0)
        try:
            list(old.calculate(n,empty,sessions,refs,ns,[target],identity))
        except ValueError as e:
            assert str(e)=='NATIVE_UNIT_CONTRACT_MISMATCH'
        else:
            raise AssertionError('Previous empty-history unit issue was not reproduced')
        fixed=list(new.calculate(n,empty,sessions,refs,ns,[target],identity))
        assert len(fixed)==61 and len({r['source_id'] for r in fixed})==61
        special=[r for r in fixed if r.get('reason')=='NO_OBSERVED_INPUT_HISTORY']
        assert special
        for row in special:
            assert row['state']=='SOURCE_NULL' and row['raw_value'] is None
            assert row['unit_basis']==new.catalog[row['source_id']]['unit']
            assert row['latest_input_available_at'] is None and not row['dependency_locators']
            assert row['signal_available_at']==target['score_at']
        historic_target=concrete_target(scope,n,'201312')
        a=list(old.calculate(n,native,sessions,refs,ns,[historic_target],identity))
        b=list(new.calculate(n,native,sessions,refs,ns,[historic_target],identity))
        assert len(a)==len(b)==61 and all(canonical(x)==canonical(y) for x,y in zip(a,b,strict=True))
    finally:
        cache.close()
    return dict(artificial_sources=61,patched_empty_history_sources=len(special),
                artificial_empty_history_state_counts=Counter(r['state'] for r in fixed),
                populated_history_equal_raw_and_metadata_keys=61,
                empty_history_ids_by_source=sorted(r['source_id'] for r in special))


if __name__=='__main__':
    executed=check_engines()
    expected,bytes_read=exact_B75_sample()
    example=expected[0]
    count=Counter(str(row.get('state',row.get('status',row.get('expected_state')))) for row in expected)
    result=dict(status='A89_PUBLIC_ARTIFICIAL_EMPTY_HISTORY_FIX_VERIFIED',pid=os.getpid(),artificial=executed,
                B75=dict(pinned_bytes=bytes_read,matched_rows=len(expected),row_field_names=sorted(example),
                         states=dict(count),non_target_expected_rows_json_decoded=0),
                A73_prepared_payload_opens=0,original_quote_opens=0,real_production_calls=0,effects_started=False)
    with (HERE/'verification.json').open('x') as file:
        json.dump(result,file,ensure_ascii=False,indent=2);file.write('\n')
    print(json.dumps(result,ensure_ascii=False),flush=True)
