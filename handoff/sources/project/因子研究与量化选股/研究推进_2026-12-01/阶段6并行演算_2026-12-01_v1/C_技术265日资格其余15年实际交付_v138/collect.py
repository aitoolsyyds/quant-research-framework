"""Check annual producer receipts and metadata without reopening roster or source bodies."""
import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path

HERE=Path(__file__).resolve().parent


def pin_bytes(path):
    raw=path.read_bytes()
    return dict(path=str(path),bytes=len(raw),sha256=sha256(raw).hexdigest()),raw


def obj(path,ref=None):
    got,b=pin_bytes(path)
    assert ref is None or got==ref
    return got,json.loads(b)


def put(name,value):
    path=HERE/name
    draft=path.with_name(path.name+'.pending')
    with draft.open('x') as stream:
        json.dump(value,stream,ensure_ascii=False,indent=2)
        stream.write('\n')
        stream.flush()
        os.fsync(stream.fileno())
    os.link(draft,path)
    draft.unlink()


def annual(root,year,ref,epochs,release):
    directory=root/year
    commit,item=obj(directory/'COMMIT.json',ref)
    idx,index=obj(directory/'index.json',item['index'])
    assert index['appointments']==epochs and index['observation_year']==year
    assert index['reason_encoding']=='DAY_LOCAL_UINT8' and index['exact_native_axis_count']==21052
    days=[x['decision_session'] for x in epochs]
    assert [x['date'] for x in index['dates']]==days and set(index['reason_codes_by_decision_date'])==set(days)
    counts=Counter()
    for record in index['dates']:
        assert set(record['counts'])<=set(index['state_codes']) and sum(record['counts'].values())==21052
        counts.update(record['counts'])
    assert counts==item['counts'] and item['price_component_slots']==counts['ELIGIBLE']*316
    assert item['approval']==release==index['approval'] and item['candidate_positions']==len(days)*21052
    arr=item['array']
    path=directory/'roster.npz'
    assert arr['path']==str(path) and arr['bytes']==path.stat().st_size and path.resolve()==path
    assert item['actual_available_at'] is item['actual_published_at'] is None and item['effects'] is False
    return dict(year=year,commit=commit,index=idx,roster=arr,observations=len(days),counts=counts,
                candidate_positions=item['candidate_positions'],price_component_slots=item['price_component_slots'],
                anchors=item['anchors'],first_observation=epochs[0]['observation_session'],
                last_observation=epochs[-1]['observation_session'],last_decision=days[-1])


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--terminal-chunk',required=True)
    a=p.parse_args()
    launch_pin,launch=obj(HERE/'native_launch.json')
    exit_status=int((HERE/'native.exit').read_text())
    rel,release=obj(Path(launch['release']['path']),launch['release'])
    root=Path(launch['out'])
    _,plan=obj(Path(release['historical_plan']['path']),release['historical_plan'])
    _,axis=obj(Path(plan['public_axis']['path']),plan['public_axis'])
    scopes={}
    for x in axis['epochs']:
        scopes.setdefault(x['observation_session'][:4],[]).append(x)
    years=release['years']
    if exit_status:
        fpin,fail=obj(root/'FAILURE.json')
        assert not (root/'READY.json').exists() and fail['pid']==launch['pid'] and fail['release']==rel
        partial=[annual(root,Path(m['path']).parent.name,m,scopes[Path(m['path']).parent.name],rel)
                 for m in fail['commits']]
        put('terminal_readback.json',dict(status='FAILED_OR_PARTIAL',real_exit=exit_status,terminal_chunk=a.terminal_chunk,
            pid=launch['pid'],pty=launch['pty'],failure=fpin,commits=partial,additional_data_body_opens=0,effects=False))
        linked=dict(failure=fpin,commits=partial)
    else:
        rp,ready=obj(root/'READY.json')
        assert ready['pid']==launch['pid'] and ready['release']==rel and ready['year_scope']==years
        assert ready['observations']==3771 and ready['candidate_positions']==79387092 and ready['full_axis_complete'] is False
        assert len(ready['commits'])==15 and '2020' not in years
        parts=[annual(root,y,r,scopes[y],rel) for y,r in zip(years,ready['commits'],strict=True)]
        counts=Counter()
        for part in parts:
            counts.update(part['counts'])
        assert counts==ready['counts'] and ready['price_component_slots']==counts['ELIGIBLE']*316
        assert not list(root.rglob('*.pending'))
        assert ready['actual_available_at'] is ready['actual_published_at'] is None and ready['price_calls']==0
        assert {(x['path'],x['bytes']) for x in ready['input_reads']}=={(x['path'],x['bytes']) for x in release['physical_input_pins'].values()}
        assert len(ready['input_reads'])==6 and all(x['exact_match'] for x in ready['input_reads'])
        assert sum(x['bytes'] for x in ready['input_reads'] if x['category']=='prepared')==1657022
        assert ready['peak_rss']<=release['caps']['rss_bytes'] and ready['control_bytes']<=release['caps']['control_bytes']
        assert parts[-1]['last_decision']=='2026-01-02' and len(ready['anchors'])==2
        put('terminal_readback.json',dict(status='PRODUCER_PASS_15_YEARS_PENDING_INDEPENDENT_QA',
            pid=launch['pid'],pty=launch['pty'],real_exit=exit_status,terminal_chunk=a.terminal_chunk,readback_pid=os.getpid(),
            release=rel,ready=rp,observations=ready['observations'],candidate_positions=ready['candidate_positions'],
            eligibility_counts=counts,eligible_316_component_denominator=ready['price_component_slots'],commits=parts,
            roster_encoded_bytes=sum(x['roster']['bytes'] for x in parts),prepared_bytes=1657022,peak_rss_bytes=ready['peak_rss'],
            observed_control_bytes=ready['control_bytes'],producer_annual_array_roundtrip=True,
            elapsed_from_runlog_creation_to_ready=Path(rp['path']).stat().st_birthtime-(HERE/'native.log').stat().st_birthtime,
            metadata_only_extra_readback=True,additional_body_opens=0,original_source_reads=0,price_calls=0,
            full_axis_complete=False,effects=False))
        linked=dict(ready=rp,commits=parts)
    own={n:pin_bytes(HERE/n)[0] for n in ('native_launch.json','native.log','native.exit','terminal_readback.json','collect.py')}
    put('delivery_manifest.json',dict(status=obj(HERE/'terminal_readback.json')[1]['status'],members=own,
        linked_producer=linked,additional_data_body_opens=0,effects=False))
    print(pin_bytes(HERE/'delivery_manifest.json')[0])


if __name__=='__main__':
    main()
