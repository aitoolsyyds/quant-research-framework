"""Verify the committed output and range ledger without opening any input body."""
from collections import Counter, defaultdict
from datetime import date
from hashlib import sha256
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
N=H.parent
B54=N/'B_PRICE265原生供给与open读集_v54'
B551=N/'B_PRICE265_open窄表恢复候选_v55_1'
B55=N/'B_PRICE265_open窄表物化_v55'


def load(path):
    return json.loads(path.read_text())


def digest(data):
    return sha256(memoryview(data)).hexdigest()


def cover(spans):
    out=[]
    for start,end in sorted(spans):
        assert start < end and (not out or out[-1][1]<=start)
        if out and out[-1][1]==start:
            out[-1]=(out[-1][0],end)
        else:
            out.append((start,end))
    return out


def main():
    started=load(H/'started.json')
    receipt=load(H/'prepared_open_v1/completion.json')
    first=load(B55/'failure.json')
    plan_buffer=(B54/'open_projection_plan.json').read_bytes()
    plan=json.loads(plan_buffer)
    original_footer=load(B54/'footer_receipt.json')
    assert receipt['state']=='EXHAUSTED_SUCCESS' and receipt['origin']=='REAL'
    assert digest(plan_buffer)==started['plan_sha256']==receipt['open_plan_sha256']
    assert started['run_id']==receipt['projection_run_id'] and receipt['projection_run_id']!=first['run_id']
    assert started['pid']==receipt['pid'] and receipt['rss_bytes']<=started['budgets']['rss']
    assert first['counters']['cache_physical']+started['budgets']['cache_physical']==2**24
    events=[json.loads(s) for s in (H/'range_ledger.jsonl').read_text().splitlines()]
    assert all(len(e['sha256'])==64 for e in events if e['event']=='read')
    start={};end={};groups={};body=defaultdict(list);footer=defaultdict(list);selection={}
    for e in events:
        key=e['kind'],e['path']
        group=key+(e.get('rg'),)
        if e['event']=='file_start':
            assert key not in start
            start[key]=e['identity']
        elif e['event']=='file_end':
            assert key not in end
            end[key]=e['identity']
        elif e['event']=='row_group':
            assert group not in groups
            groups[group]=e
        elif e['event']=='read' and e['phase']=='BODY':
            body[group].append((e['offset'],e['offset']+e['bytes']))
        elif e['event']=='read' and e['phase']=='FOOTER':
            footer[key].append({k:e[k] for k in ('offset','bytes','sha256')})
        elif e['event']=='selection':
            assert group not in selection
            selection[group]=e['selected_rows']
        else:
            raise AssertionError('Unknown range ledger event')
    assert start==end and Counter(k[0] for k in start)==dict(source=14,cache=1)
    assert set(groups)==set(body)
    expected_groups={
        ('source',f['source']['path'],rg['row_group']):rg for f in plan['files'] for rg in f['row_groups']}
    assert {k for k in groups if k[0]=='source'}==set(expected_groups)==set(selection)
    for k,rg in expected_groups.items():
        actual=groups[k]
        assert actual['columns']==plan['columns'] and actual['rows']==rg['rows']
        assert actual['compressed_bytes']==rg['compressed_bytes']
        assert cover(body[k])==cover([(c['offset'],c['offset']+c['compressed_bytes']) for c in rg['chunks']])
    for old in original_footer['footer_objects']:
        assert footer['source',old['path']]==old['ranges']
    cache_groups={k:v for k,v in groups.items() if k[0]=='cache'}
    assert set(k[2] for k in cache_groups)==set(range(1314))
    assert all(v['columns']==['native_security_id','date','source_row_id'] for v in cache_groups.values())
    assert sum(v['rows'] for v in cache_groups.values())==46114
    for file in start:
        cover([span for k,spans in body.items() if k[:2]==file for span in spans])
    measured=Counter()
    for (kind,_),rows in footer.items():
        measured[kind,'footer']+=sum(x['bytes'] for x in rows)
    for (kind,_,_),rows in body.items():
        measured[kind,'body']+=sum(end-start for start,end in rows)
    source_rows=sum(v['rows'] for k,v in groups.items() if k[0]=='source')
    assert source_rows==receipt['reads']['decoded']==9_955_100
    assert measured['source','footer']==receipt['reads']['source_footer']==307_131
    assert measured['source','body']==receipt['reads']['source_body']==78_581_244
    cache_physical=measured['cache','footer']+measured['cache','body']
    cumulative=cache_physical+first['counters']['cache_physical']
    assert cache_physical==receipt['reads']['cache_physical']<=started['budgets']['cache_physical']
    assert cumulative<=2**24
    assert receipt['reads']['decoded_cache_keys']<=started['budgets']['decoded_cache_keys']

    output=(H/'prepared_open_v1/open_observed.parquet').read_bytes()
    assert len(output)==receipt['open_parquet_bytes'] and digest(output)==receipt['open_parquet_sha256']
    table=pq.read_table(pa.BufferReader(output),use_threads=False)
    schema=pa.schema([('permaticker',pa.int64()),('date',pa.date32()),('source_row_id',pa.int64()),('open',pa.float64())])
    assert table.schema==schema
    sink=pa.BufferOutputStream()
    with pa.ipc.new_stream(sink,schema) as writer:
        writer.write_table(table.combine_chunks())
    assert digest(sink.getvalue())==receipt['open_content_sha256']
    bounds={int(k):tuple(map(date.fromisoformat,v)) for k,v in plan['source_input_ranges'].items()}
    ids, days, ordinals=(table[k].to_pylist() for k in schema.names[:3])
    keys=set(zip(ids,days))
    assert all(p in bounds and bounds[p][0]<=d<=bounds[p][1] for p,d in keys)
    assert all(type(o) is int and o>=0 for o in ordinals) and set(ids)==set(bounds)
    assert len(keys)==len(set(ordinals))==len(table)==sum(selection.values())==receipt['projection_rows']
    assert table['open'].null_count==receipt['arrow_nulls']
    print(json.dumps(dict(state='PASS_COMMITTED_ONLY_NO_INPUT_REOPEN',run_id=receipt['projection_run_id'],
        native_output_count=len(set(ids)),source_groups=len(expected_groups),cache_key_groups=len(cache_groups),
        source_selected_chunk_count=sum(len(g['chunks']) for g in expected_groups.values()),
        exact_rows=len(table),per_native_rows=dict(sorted(Counter(ids).items())),
        cache_footer_bytes=measured['cache','footer'],cache_key_page_bytes=measured['cache','body'],
        cache_cumulative_bytes=cumulative,physical_source_range_ledger_overlap=0,
        open_content_sha256=receipt['open_content_sha256'],output_parquet_bytes=len(output),
        original_b51_or_source_body_reads_by_verifier=0),ensure_ascii=False))


if __name__=='__main__':
    main()
