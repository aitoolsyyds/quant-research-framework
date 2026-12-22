"""Read D66's committed output and frozen controls. Never open producer inputs."""
from collections import Counter
from datetime import datetime
from pathlib import Path
import argparse
import hashlib
import io
import json

import numpy as np

HERE = Path(__file__).resolve().parent
D63 = HERE.parent / 'D_四锚点参考节点与资格供给_v63'
D65 = HERE.parent / 'D_资格节点边界与压缩预算修复_v65'
RUN = D65 / 'real_roster_recovery_v2'
MIB = 1 << 20
CONTROLS = {}
OUTPUT = {}
PRODUCER_HASH = '846c5c8a9a5a92081f8668dfa7b19d8c624c1b0eab7cd67cab53af2226f5043b'
NODES_HASH = '99fff2d96b33d899a1d4b7a35f78dd2f547033bf9011d0c62e458a02d932696a'
READSET_HASH = 'ccd3ac08b006dd5e2b20e663eb2fd0239a1772212971213f0e851754025873dc'


def grab(path, catalog, expected=None):
    with path.open('rb') as stream:
        raw = stream.read(16*MIB+1)
    assert len(raw) <= 16*MIB and str(path) not in catalog
    sha = hashlib.sha256(raw).hexdigest()
    if expected:
        assert sha == expected, path
    catalog[str(path)] = dict(bytes=len(raw),sha256=sha)
    return raw


def doc(path, catalog, expected=None):
    return json.loads(grab(path,catalog,expected))


def save(name, value):
    with (HERE/name).open('x') as stream:
        json.dump(value,stream,indent=2,ensure_ascii=False)
        stream.write('\n')


def inspect_arrays(raw, index, roster_nodes, release):
    with np.load(io.BytesIO(raw),allow_pickle=False) as archive:
        required={'native','master_line','date','state','reason','exchange_line','sic_line','life_line','transition_packbits'}
        assert set(archive.files)==required
        arrays={name:archive[name] for name in required}
    days=sorted(roster_nodes)
    count=release['candidate_count']
    state=arrays['state']
    reasons=arrays['reason']
    native=arrays['native']
    assert np.array_equal(arrays['date'],np.array(days)) and len(days)==109
    assert native.dtype==np.int64 and native.ndim==1 and len(native)==count
    assert len(np.unique(native))==count and np.all(native>0)
    assert np.array_equal(arrays['master_line'],np.arange(2,count+2,dtype=np.int32))
    matrix_shape=len(days),count
    assert state.shape==reasons.shape==matrix_shape
    assert state.dtype==reasons.dtype==np.uint8
    assert np.isin(state,[0,1,2]).all()
    decoded={int(code):name for name,code in index['reason_codes'].items()}
    assert len(decoded)==len(index['reason_codes'])
    assert set(np.unique(reasons).tolist())==set(decoded)
    allowed=np.array([1 if decoded[i]=='ELIGIBLE_VENDOR_RECONSTRUCTION'
        else 2 if decoded[i].startswith('UNKNOWN_') else 0 for i in range(len(decoded))],dtype=np.uint8)
    assert np.array_equal(allowed[reasons],state)
    for name in ('exchange_line','sic_line','life_line'):
        a=arrays[name]
        assert a.shape==matrix_shape and a.dtype==np.int32 and np.all((a==0)|(a>=2))
    assert np.all(arrays['life_line']>=2)
    assert np.array_equal(arrays['life_line'],np.broadcast_to(arrays['life_line'][0],matrix_shape))
    assert len(np.unique(arrays['life_line'][0]))==count
    transition=arrays['transition_packbits']
    assert transition.dtype==np.uint8 and transition.shape==(len(days),(count+7)//8)
    bits=np.unpackbits(transition,axis=1,bitorder='little')
    assert not np.any(bits[:,count:])
    moments=[]
    for i,(day,actual) in enumerate(zip(days,index['dates'],strict=True)):
        assert actual['date']==day
        expected=[dict(key=n['key'],policy=n['policy'],known_at=n['known_at_model']) for n in roster_nodes[day]]
        assert actual['nodes']==expected and all(x['known_at'] for x in expected)
        assert sum(actual['counts'].values())==count
        for name,code in index['state_codes'].items():
            assert actual['counts'].get(name,0)==int(np.count_nonzero(state[i]==code))
        moments.append(dict(day=day,counts=actual['counts'],nodes=expected,
                            transition_adjacent=int(bits[i,:count].sum())))
    totals={name:int(np.count_nonzero(state==code)) for name,code in index['state_codes'].items()}
    reason_counts=Counter()
    for code,qty in zip(*np.unique(reasons,return_counts=True),strict=True):
        reason_counts[decoded[int(code)]]=int(qty)
    return dict(native=native,state=state,moments=moments,state_totals=totals,
                reason_counts=dict(reason_counts),line_zero_counts={k:int(np.count_nonzero(arrays[k]==0))
                    for k in ('exchange_line','sic_line','life_line')},
                transition_adjacent_count=int(bits[:,:count].sum()))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--exit',type=int,required=True)
    parser.add_argument('--terminal-chunk',required=True)
    args=parser.parse_args()
    preflight=doc(HERE/'preflight.json',CONTROLS)
    release_path=next(Path(p) for p in preflight['source_control'] if p.endswith('D66修复版109日资格名册恢复放行_v1.json'))
    release=doc(release_path,CONTROLS,preflight['source_control'][str(release_path)]['sha256'])
    pro=doc(D65/'delivery_manifest.json',CONTROLS,PRODUCER_HASH)
    assert all(len(b:=grab(D65/name,CONTROLS,pin['sha256']))==pin['bytes']
               for name,pin in pro['members'].items())
    required_root=(RUN/'receipt.json')
    receipt=doc(required_root,OUTPUT)
    assert receipt['pid']==11272 and receipt['actual_exit']==args.exit
    rs=doc(D63/'scope/prepared_readset.json',CONTROLS,READSET_HASH)
    r=release
    got=receipt['actual_reads']
    assert len({x['path'] for x in got})==len(got)
    expected={v['path']:v['bytes'] for v in rs['files_once'].values()}
    assert all(x['path'] in expected and x['bytes']==expected[x['path']] and x['exact_match']
               for x in got)
    payload=receipt['prepared_bytes']
    cumulative=preflight['previous_prepared_bytes']+payload
    runtime_control=sum(x['bytes'] for x in got if x['category']=='control')
    terminal=dict(pid=receipt['pid'],session=76339,pty_start_chunk='4c7d49',terminal_chunk=args.terminal_chunk,
        actual_exit=args.exit,elapsed_seconds=receipt['elapsed_seconds'],rss_peak_bytes=receipt['rss_peak'])
    common=dict(terminal=terminal,producer_receipt=OUTPUT[str(required_root)],prepared_bytes=payload,
        runtime_control_inputs_bytes=runtime_control,cumulative_prepared_read_bytes=cumulative,
        preparation_read_ledger=got,frozen_D65_members_reverified=len(pro['members']),
        forbidden_source_body_reads=receipt['actual_quote_financial_or_formula_reads'])
    if args.exit!=0:
        common.update(status='D66_FAILED_RETAINED_NO_RETRY',error=receipt.get('error'),
                      observed_paths=[str(p) for p in sorted(RUN.iterdir())],retry_started=False)
        save('failed_delivery.json',common)
        print(json.dumps(common,ensure_ascii=False),flush=True)
        return
    assert len(got)==6 and {x['path']:x['bytes'] for x in got}==expected
    assert payload==r['prepared_inputs_bytes_once'] and cumulative==r['expected_cumulative_prepared_bytes']
    assert receipt['status']=='COMPLETE_INPUT_ONLY_WAIT_INDEPENDENT_ACCEPTANCE'
    assert receipt['rss_peak']<=r['rss_cap'] and receipt['inflate_cap']==r['inflate_cap']
    assert receipt['inflated_bytes']==37947763
    assert {p.name for p in RUN.iterdir()}=={'index.json','rosters.npz','receipt.json'}
    plan=doc(D63/'scope/nodes.json',CONTROLS,NODES_HASH)
    node_map={}
    for n in plan['nodes']:
        if n['is_XNAS_roster']:
            node_map.setdefault(n['date_key'],[]).append(n)
            assert n['actual_available_at'] is None and n['actual_published_at'] is None
    assert sum(map(len,node_map.values()))==113 and len(node_map)==109
    index=doc(RUN/'index.json',OUTPUT)
    assert index['origin']=='REAL_NATIVE_PREPARED_QUALIFICATION_ONLY' and index['formula_calls']==0
    assert index['actual_published_at'] is None and index['actual_available_at'] is None
    assert index['exact_native_axis_count']==21052 and index['selected_targets_are_separate']
    assert index['state_codes']=={'EXCLUDED':0,'ELIGIBLE':1,'UNKNOWN':2}
    assert index['source_locator_pins']=={Path(x['path']).name:x for x in rs['engine_source_reference_only']}
    rosters=grab(RUN/'rosters.npz',OUTPUT,receipt['roster_sha256'])
    data=inspect_arrays(rosters,index,node_map,release)
    assert receipt['roster_bytes']==len(rosters)
    assert data['state'].size==receipt['candidate_rows']==release['candidate_slots']
    assert sum(data['state_totals'].values())==release['candidate_slots']
    assert len(index['independent_A66_state_comparisons'])==receipt['anchor_A66_matches']==8
    anchor_checks=[]
    dates={x['day']:i for i,x in enumerate(data['moments'])}
    for period,a in plan['anchors'].items():
        expected_lanes=[['month_end',period,a['endpoint']],['next_session',period,a['delayed_date']]]
        assert all(lane in index['independent_A66_state_comparisons'] for lane in expected_lanes)
        ids=data['native'][data['state'][dates[a['delayed_date']]]==1]
        assert len(ids)==a['delayed_eligible_count'] and set(a['selected_native_ids'])<=set(ids.tolist())
        anchor_checks.append(dict(period=period,delayed_eligible=int(len(ids)),pilot_ids_present=4))
    output_bytes=sum(v['bytes'] for v in OUTPUT.values())
    assert output_bytes<r['output_cap']
    readback=dict(status='D66_MATERIALIZED_READBACK_PASS_PENDING_INDEPENDENT_DATA_QA',**common,
        dates=len(node_map),xnas_nodes=113,candidate_rows=receipt['candidate_rows'],
        exact_native_axis=21052,origin=index['origin'],actual_published_at=None,actual_available_at=None,
        status_totals=data['state_totals'],reason_totals=data['reason_counts'],
        transition_adjacent_slots=data['transition_adjacent_count'],
        locator_missing_slots=data['line_zero_counts'],
        date_counts=data['moments'],anchor_checks=anchor_checks,
        A66_full_axis_matches_as_recorded_by_producer=index['independent_A66_state_comparisons'],
        locator_contract='Master/life/exchange/SIC source CSV lines are verified on the frozen producer path; exact retained table pins accompany index. Paired-event/transition details can be replayed with that prepared source and frozen predicates. The compressed roster stores the transition flag. Zero optional interval locator is explicit missing.',
        output_files=OUTPUT,readback_control_bytes=sum(x['bytes'] for x in CONTROLS.values()),
        producer_output_total_bytes=output_bytes,checked_at=datetime.now().astimezone().isoformat(),
        no_formula_label_effects=True)
    save('readback.json',readback)
    print(json.dumps({k:readback[k] for k in ('status','terminal','dates','xnas_nodes','candidate_rows','status_totals',
        'runtime_control_inputs_bytes','prepared_bytes','cumulative_prepared_read_bytes','producer_output_total_bytes',
        'anchor_checks')},ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
