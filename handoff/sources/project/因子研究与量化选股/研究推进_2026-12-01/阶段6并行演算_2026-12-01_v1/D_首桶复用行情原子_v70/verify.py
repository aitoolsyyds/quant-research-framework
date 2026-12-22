"""Read produced D70 tapes and frozen controls only."""
from datetime import date
import hashlib
import json
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

H=Path(__file__).resolve().parent
D67=H.parent/'D_剩余39共享输入适配_v67'
RUN=D67/'market_bucket08_v1'


def pin(path):
    raw=path.read_bytes()
    return raw,dict(path=str(path),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())


def write(name,d):
    with (H/name).open('x') as f:
        json.dump(d,f,ensure_ascii=False,indent=2);f.write('\n')


def main():
    pa.set_cpu_count(2);pa.set_io_thread_count(2)
    receipt,receipt_pin=pin(RUN/'receipt.json')
    r=json.loads(receipt)
    pre=json.loads((H/'preflight.json').read_bytes())
    assert r['status']=='INPUT_TAPES_ONLY_WAIT_QA' and r['pid']==16227 and r['raw_reads']==[]
    assert r['real_factor_calls']==0 and r['bucket']==8 and r['rss']<=2**30
    ledger=r['bound_reads']
    found={p['path']:p['bytes'] for p in ledger if p['kind']=='prepared'}
    assert found=={i['path']:i['bytes'] for i in pre['cache_stat_pins']}
    assert len(ledger)==len({p['path'] for p in ledger})==17 and sum(found.values())==63320321
    g=json.loads((D67/'geometry_v1/geometry.json').read_bytes())['buckets']['8']
    expected={'daily_quote_atoms.parquet':45261,'beta_post2020_daily_atoms.parquet':144641,'monthly_observed_atoms.parquet':14286}
    files={'receipt.json':receipt_pin}
    results={}
    for name,qty in expected.items():
        raw,p=pin(RUN/name)
        shape=r['tapes'][name]
        assert p['bytes']==shape['bytes'] and p['sha256']==shape['sha256']
        reader=pq.ParquetFile(pa.BufferReader(raw))
        t=reader.read(use_threads=False)
        assert reader.metadata.num_rows==len(t)==shape['rows']==qty
        assert [(f.name,str(f.type)) for f in t.schema]==[tuple(e) for e in shape['schema']]
        ids=t['permaticker'].to_pylist()
        assert all(n%64==8 for n in ids) and set(ids)<=set(g['candidate_ids'])
        key='month' if name.startswith('monthly') else 'date'
        k=t[key].to_pylist()
        assert len(set(zip(ids,k,strict=True)))==qty
        assert t['assumed_available_at'].type==pa.timestamp('ns',tz='UTC')
        assert t['assumed_available_at'].null_count==0
        domain={}
        if name.startswith('daily'):
            assert t['available_at'].null_count==t['published_at'].null_count==qty
            bounds=[(date.fromisoformat(lo),date.fromisoformat(hi),set(ids)) for lo,hi,ids in g['daily_bounds']]
            assert all(any(lo<=d<=hi and n in pp for lo,hi,pp in bounds) for n,d in zip(ids,k,strict=True))
            assert t['source_row_id'].type==pa.int64()
            domain=dict(actual_published_null=qty,actual_available_null=qty,selected_geometry_membership=True)
        elif name.startswith('beta'):
            assert min(k)>=date(2021,1,1) and max(k)<=date(2025,12,31)
            state=t['return_status'].to_pylist()
            assert all(0<=o<=7 for o in state)
            assert t['previous_source_row_id'].type==pa.int64()
            assert all((r is None)==(s!=0) for r,s in zip(t['price_index_return'].to_pylist(),state,strict=True))
            domain=dict(candidate_dates=[min(k).isoformat(),max(k).isoformat()],complete_reference_market=False)
        else:
            assert set(ids)<=set(g['monthly_reference_union'])
            assert pc.all(t['source_observed_month_row']).as_py()
            assert t['endpoint_source_row_id'].type==pa.int64()
            domain=dict(source_observed_months_only=True,nominal_and_adjusted_separate=True)
        files[name]=p
        results[name]=dict(rows=qty,bytes=p['bytes'],sha256=p['sha256'],
                           candidates=len(set(ids)),model_clock_rows=qty,**domain)
    compressed=sum(v['bytes'] for v in files.values())
    assert compressed<33554432 and r['V16_input_qc']['source_rows']==790079 and r['V16_input_qc']['clock_mismatches']==0
    result=dict(status='D70_BUCKET08_ATOMS_MATERIALIZED_OUTPUT_READBACK_WAIT_INDEPENDENT_QA',
        terminal=dict(pid=16227,pty_session=88435,exit=0,start_chunk='797e7c',terminal_chunk='997421'),
        prepared_bytes=63320321,controls_bytes=sum(i['bytes'] for i in ledger if i['kind']=='control'),
        same_buffer_verified_paths=len(found),original_quote_body_or_footer=0,old_beta_fiscal=0,
        factor_calls=0,volume_final_assembly=0,rss_peak_bytes=r['rss'],output_total_bytes=compressed,
        tape_results=results,linked_outputs=files,readback_reopened_A73_inputs=0)
    write('readback.json',result)
    own={q.name:pin(q)[1] for q in sorted(H.iterdir()) if q.is_file()}
    assert sum(x['bytes'] for x in own.values())+compressed<33554432
    write('delivery_manifest.json',dict(status=result['status'],own_members=own,linked_outputs=files,numeric_factors_released=False))
    write('DATA_READY.json',dict(status=result['status'],manifest=pin(H/'delivery_manifest.json')[1]))
    print(json.dumps(dict(manifest=pin(H/'delivery_manifest.json')[1],results=results,prepared_bytes=63320321),ensure_ascii=False))


if __name__=='__main__':main()
