"""Regression tests for the three preflight findings and rich-frame read order."""
from copy import deepcopy
from datetime import date
from hashlib import sha256
import json
import os
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from batch_axis import make_plan
from thinrunner import (HERE, Inputs, PreparedCache, frozen_context,
                        require_prepared_scope, staged_phase_axis)


def reject(fn,message):
    try:
        fn()
    except ValueError as e:
        assert message in str(e),(message,str(e))
    else:
        raise AssertionError(message)


def build_plan():
    months=[f'2015{m:02}' for m in range(1,13)]
    membership={m:([64,128] if m==months[0] else [64]) for m in months}
    clocks={}
    for m in months:
        next_month=(date(2016,1,1) if m==months[-1] else date(2015,int(m[-2:])+1,1)).isoformat()
        clocks[m]=dict(observation_endpoint=f'{m[:4]}-{m[4:]}-15',
          baseline_B53_at=f'{next_month}T20:00:00+00:00',
          score_at=f'{next_month}T20:00:01+00:00',
          qualification_model_at=f'{next_month}T20:00:01+00:00',
          actual_qualification_published_at=None)
    return make_plan(0,2015,membership,clocks,[f'ART_{i:02}' for i in range(61)])


def absent_and_duplicate():
    plan=build_plan()
    assert len(staged_phase_axis(plan))==793
    bad=deepcopy(plan)
    bad['phase_keys']['H1']['microbatches'][0]['native_ids'].append(64)
    reject(lambda:staged_phase_axis(bad),'DUPLICATE_OR_EMPTY_MICROBATCH_NATIVE_AXIS')
    folder=HERE/'tests_synthetic_parts'
    folder.mkdir()
    f=folder/'not_opened.parquet'
    window=dict(path=str(f),cache_row_group=0,day_start='1997-12-31',part_sha256='a'*64)
    complete=dict(run_id='synthetic',source_groups=[dict(facts=dict(path=str(f),sha256='a'*64))],
                  natives_without_observations=[])
    index=dict(run_id='synthetic',accepted_range=['1997-12-31','2025-12-31'],
               observations={'64':{'windows':[window]},'128':{'windows':[]}})
    scope=plan['exact_scope']
    allowed=set()
    reject(lambda:require_prepared_scope(scope,complete,index,folder,allowed),'EXACT_NATIVE_PREPARED')
    assert allowed==set()
    complete['natives_without_observations']=[128]
    require_prepared_scope(scope,complete,index,folder,allowed)
    assert allowed=={f}
    index['observations'].pop('128')
    require_prepared_scope(scope,complete,index,folder,set())
    index['observations']['128']=dict(windows=[dict(window,cache_row_group=1)])
    reject(lambda:require_prepared_scope(scope,complete,index,folder,set()),'EXACT_NATIVE_PREPARED')
    # An indexed history that starts after this signal is a legitimate empty prefix.
    index['observations']['128']['windows'][0]['day_start']='2020-01-01'
    complete['natives_without_observations']=[]
    require_prepared_scope(scope,complete,index,folder,set())
    return folder


def full_frame_first(folder):
    rx=Inputs()
    _,c,p,_,_,rich=frozen_context(rx)
    t=pa.Table.from_pylist([
        dict(native_security_id=64,date=date(2014,12,30),open=40.0,open_domain_ready=True,open_purpose_quality_ready=True),
        dict(native_security_id=64,date=date(2016,1,4),open=50.0,open_domain_ready=True,open_purpose_quality_ready=True),
    ],schema=rich)
    expected=p.exact_hash(t)
    cases={}
    for tag,sample in (
        ('valid',t),
        ('changed_open_only',t.set_column(t.schema.get_field_index('open'),'open',pa.array([41.,50.]))),
        ('missing_open_column',t.drop(['open'])),
    ):
        path=folder/f'{tag}.parquet'
        pq.write_table(sample,path)
        b=path.read_bytes()
        d=dict(path=str(path),bytes=len(b),sha256=sha256(b).hexdigest())
        w=dict(path=str(path),cache_row_group=0,day_start='2014-12-30',rows=2,part_sha256=d['sha256'],hash=expected)
        cache=PreparedCache(rx,c,p,rich,dict(source_groups=[dict(facts=d)]),
                            dict(observations={'64':{'windows':[w]}}),folder)
        try:
            if tag=='valid':
                out=cache.native(64,'2015-12-31')
                assert out.schema.equals(p.SCHEMA,check_metadata=True) and len(out)==1 and 'open' not in out.column_names
                assert out['date'].to_pylist()==[date(2014,12,30)]
                assert cache.cache_physical_events[0]['logical_hash']==expected
                assert cache.cache_physical_events[0]['excluded_after_native_cap']==1
                cases[tag]='full_frame_hash_and_schema_then_role_projection'
            else:
                reason=('EXACT_OWNED_NATIVE_ARROWS' if tag=='changed_open_only' else 'OWNED_CACHE_FOOTER_SCHEMA')
                reject(lambda:cache.native(64,'2015-12-31'),reason)
                if tag=='missing_open_column':
                    assert sum(m.counts['body'] for m in cache.meters)==0
                cases[tag]=reason
        finally:
            cache.close()
    return cases


if __name__=='__main__':
    folder=absent_and_duplicate()
    frames=full_frame_first(folder)
    out=dict(status='A84_THREE_PREFLIGHT_AND_RICH_FRAME_TESTS_PASS',pid=os.getpid(),
             empty_unknown='rejected',explicit_absence_empty_placeholder='accepted',
             explicit_absence_no_placeholder='accepted',absence_with_rows='rejected',
             repeated_microbatch_native='rejected',future_only_window_body_not_selected='validated',
             real_parquet_opens=0,real_calculations=0,rich_frame_checks=frames,effects_started=False)
    with (HERE/'verification.json').open('x') as f:
        json.dump(out,f,ensure_ascii=False,indent=2); f.write('\n')
    print(json.dumps(out,ensure_ascii=False),flush=True)
