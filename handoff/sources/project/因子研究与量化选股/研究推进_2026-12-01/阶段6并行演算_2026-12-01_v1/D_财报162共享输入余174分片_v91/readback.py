"""Verify D91 source ledger and all part commit metadata; no source-page reopen."""
from collections import Counter
import gzip
import json
import os
from pathlib import Path

import pyarrow.parquet as pq

from prepare_remaining import H, ORD, pin

R=H/'run_v1'

def obj(q):
    return json.loads(q.read_bytes())

def signature(line,n):
    return tuple(line[k] for k in ('path','role','rg','offset',n))

def main():
    plan=obj(H/'remaining174_exact_readset.json')
    plan_parts=plan['parts']
    run=obj(R/'result.json')
    native=obj(H/'native_execution.json')
    launch=obj(R/'launch.json')
    assert native['terminal_exit']==0 and native['pid']==launch['pid']
    assert run['status']=='D91_ALL174_COMMITTED_SAME_BUFFER_VERIFIED_INPUT_ONLY'
    assert run['prefix_original_page_reopens']==run['original_reference_reopens']==run['source_footer_reopens']==0
    assert run['formula_calls']==run['labels_effects']==0
    expected={(r['source']['path'],role,g['rg'],off,n) for p in plan_parts
              for role,r in p['roles'].items() for g in r['groups'] for off,n,_ in g['spans']}
    assert len(expected)==65394 and sum(x[-1] for x in expected)==plan['body_bytes']==963590944
    remaining=set(expected)
    inflight=set()
    notices=Counter()
    commit_marks=[]
    snapshot=plan['snapshot']
    with (R/'read_ledger.jsonl').open('rb') as stream:
        for line in stream:
            x=json.loads(line)
            event=x['event']
            notices[event]+=1
            if event=='PAGE_STARTED':
                k=signature(x,'requested_bytes')
                assert k in remaining and k not in inflight
                inflight.add(k)
            elif event=='PAGE_RETURNED':
                k=signature(x,'bytes')
                assert k in inflight and k in remaining
                inflight.remove(k)
                remaining.remove(k)
            elif event=='PART_COMMITTED':
                commit_marks.append(x)
            elif event in ('REUSED_SNAPSHOT_STARTED','REUSED_SNAPSHOT_RETURNED'):
                assert x['pin']==snapshot
            else:
                assert event in {'STARTED','LANE_STARTED','LANE_RETURNED','COMPLETE'}
    assert not remaining and not inflight
    assert notices['PAGE_STARTED']==notices['PAGE_RETURNED']==len(expected)==run['body_pages']
    assert notices['REUSED_SNAPSHOT_STARTED']==notices['REUSED_SNAPSHOT_RETURNED']==1
    assert notices['LANE_STARTED']==notices['LANE_RETURNED']==174*3
    assert notices['STARTED']==notices['COMPLETE']==1 and notices['PART_COMMITTED']==174
    index=obj(R/'combined_177_index.json')
    assert index['ordered_parts'][:3]==plan['excluded_prefix']
    assert index['total_physical_parts']==len(index['ordered_parts'])==177
    assert len({x['part_id'] for x in index['ordered_parts']})==177
    assert index['report_catalog_complete'] is index['qualification_asserted'] is index['final_pit_claim'] is False
    aggregate=Counter()
    dims=Counter()
    clocks=Counter()
    ids=Counter()
    size=0
    for i,(s,p,e) in enumerate(zip(plan_parts,index['ordered_parts'][3:],commit_marks,strict=True),1):
        assert s['part_id']==p['part_id']==e['part_id'] and p['ordinal_range']==s['ordinal']
        assert e['number']==i and e['commit']==p['commit']
        commit_path=Path(p['commit']['path'])
        assert pin(commit_path)==p['commit']
        cm=obj(commit_path)
        assert cm['files'].keys()=={'facts','quality','keys','report_context'}
        assert cm['counts']==p['counts'] and cm['same_buffer_comparison']==p['same_buffer_comparison']
        assert cm['counts']['physical_rows']==s['ordinal'][1]-s['ordinal'][0]+1
        local=p['same_buffer_comparison']; n=p['rows']
        assert local['retained_rows']==n and local['amount_decimal_slots']==n*30
        assert local['quality_slots']==n*75 and local['ordinal_slots']==n*3 and local['all_input_field_slots']==n*126
        assert local['compared_persisted_outputs'] and not local['original_source_reopen']
        aggregate.update({k:v for k,v in local.items() if type(v) is int})
        dims.update(cm['counts']['primary']);clocks.update(cm['counts']['model_clock']);ids.update(cm['counts']['direct_binding'])
        for v in cm['files'].values():
            q=Path(v['path'])
            assert q.parent==commit_path.parent and q.is_file() and q.stat().st_size==v['bytes'] and v['rows']==n
            size+=v['bytes']
            if i in (1,87,174):
                assert {k:v[k] for k in ('path','bytes','sha256')}==pin(q)
        if i in (1,87,174):
            f,q,k=(pq.read_table(cm['files'][role]['path'],columns=[ORD],use_threads=False) for role in ('facts','quality','keys'))
            with gzip.open(cm['files']['report_context']['path'],'rb') as inp:
                cx=[json.loads(line) for line in inp]
            axis=f[ORD].to_pylist()
            assert q[ORD].to_pylist()==k[ORD].to_pylist()==axis==[r[ORD] for r in cx]
            assert all(r['report_catalog_complete'] is r['qualification_asserted'] is False
                       and r['actual_published_at'] is r['actual_available_at'] is None for r in cx)
    assert aggregate==run['counts']['same_buffer']
    assert aggregate['retained_rows']==run['retained_rows'] and index['retained_total']==run['retained_rows']+15001
    assert dims==run['counts']['primary'] and clocks==run['counts']['model_clock'] and ids==run['counts']['direct_binding']
    assert sum(dims.values())==3185146
    assert len(list((R/'staging').iterdir()))==0
    own_total=sum(p.stat().st_size for p in R.rglob('*') if p.is_file())
    assert own_total<=2<<30 and run['peak_rss_bytes']<=2<<30 and run['control_bytes']<=64<<20
    assert run['actual_threads']==run['actual_io_threads']==2
    out=dict(status='D91_TYPED_PREPARATION_STRUCTURE_AND_SAME_BUFFER_RECEIPTS_READBACK_PASS_PENDING_QA',
      readback_pid=os.getpid(),source_read_once_pages=len(expected),source_typed_body_bytes=run['body_bytes'],
      scope_new_parts=174,scope_combined_parts=177,scope_new_physical_rows=3185146,scope_combined_physical_rows=3240442,
      same_buffer_counts=dict(aggregate),dimensions=dict(dims),nominal_clocks=dict(clocks),native_binding=dict(ids),
      new_output_bytes=own_total,body_packet_output_bytes=size,retained_total=index['retained_total'],
      first3_original_column_pages_reopened=0,original_references_reopened=0,old_prepared_snapshot_reused_once=True,
      first3_same_buffer_verified=False,structural_packet_spot_checks=[1,87,174],
      control_bytes=run['control_bytes'],peak_rss_bytes=run['peak_rss_bytes'],seconds=run['seconds'],native=native,
      formula_calls=0,effect_calls=0)
    with (H/'readback.json').open('x') as f:
        json.dump(out,f,ensure_ascii=False,indent=2);f.write('\n')
    print(out['status'],out['same_buffer_counts'],out['retained_total'],out['new_output_bytes'],flush=True)

if __name__=='__main__':
    main()
