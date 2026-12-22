"""Independent structural checks on the emitted byte plan and calibration alternatives."""
from collections import Counter
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import json
import os

from build_plan import A66, CTL, H, MIB, OVER, P, ID_AXIS, COLUMNS, bootstrap

def main():
    c,pins,bootstrap_reads=bootstrap()
    io=c.Inputs(dict(control=64*MIB-sum(x['bytes'] for x in bootstrap_reads)))
    def owned(n):
        return json.loads((H/(n+'.json')).read_bytes())
    plan=owned('exact_quote_readset')
    run=owned('execution')
    clock=owned('qualification_scoring_clock_profile')
    cal=owned('calibration_scope_and_execution')
    old=io.load(P/'A_试点网格与物理读集_v60/first61_exact_price_readset.json',
                '6a520f92a2330ba7ba277f10cf40ae3a858b46c5490a82d9b153f1e6b5523011')
    touches={k['source']['path']:{q['row_group']:q['chunks'] for q in k['row_groups']}
             for k in old['physical_parts']}
    checked=Counter()
    for f in plan['physical_parts']:
        name=f['source']['path']
        assert f['source_identity']['before_after_stat']==list(c.identity(Path(name)))
        listed=[]
        typed_ranges=[]
        for r in f['row_groups']:
            assert [x['column'] for x in r['chunks']]==list(COLUMNS)
            for chunk in r['chunks']:
                assert 4<=chunk['offset']<chunk['end_exclusive']<=f['parquet_footer_start']
                assert chunk['compressed_bytes']==chunk['end_exclusive']-chunk['offset']
                typed_ranges.append((chunk['offset'],chunk['end_exclusive']))
                listed.append(chunk['compressed_bytes'])
                checked['distinct_half_open_chunk_ranges']+=1
            if r['row_group'] in touches.get(name,{}):
                inherited=touches[name][r['row_group']]
                assert inherited==[{k:x[k] for k in ('column','offset','compressed_bytes')} for x in r['chunks']]
                checked['A60_independent_exact_offsets']+=len(inherited)
            checked['row_groups']+=1
        order=sorted(typed_ranges)
        assert all(x[1]<=y[0] for x,y in zip(order,order[1:]))
        assert c.merge(order)==[tuple(x) for x in f['legal_half_open_ranges']]
        assert sum(listed)==f['total_compressed_bytes']
        assert [r['row_group'] for r in f['row_groups']]==list(range(len(f['row_groups'])))
        checked['compressed_bytes']+=sum(listed)
        checked['parts']+=1
    assert checked==Counter(parts=64,row_groups=731,distinct_half_open_chunk_ranges=9503,
                            A60_independent_exact_offsets=2236,compressed_bytes=1406492152)
    assert run['quote_body_bytes']==0 and run['overlay_all_opens']==run['qualification_source_opens']==0
    assert run['footer_bytes']==sum(x['footer_bytes'] for x in run['footer_reads'])==1403369
    k=[]
    for x in [*cal['dense_endpoints'],*cal['overlay_endpoints']]:
        assert len(x['native_ids'])*61==x['raw_keys']
        p=next(r for r in clock['periods'] if r['period_id']==x['period_id'])
        s=datetime.fromisoformat(x['scoring_model_clock'])
        assert s==datetime.fromisoformat(p['original_qualification_model_clock'])
        assert s>datetime.fromisoformat(p['B53_score_close_candidate'])
        k.extend((x['period_id'],n,src,'raw') for n in x['native_ids'] for src in cal['expected_counts']['source_ids'])
    assert len(k)==len(set(k))==16287
    assert sha256(c.canonical(sorted(k))).hexdigest()==cal['expected_key_sha256']

    # Do not read either overlay Parquet or the old scope-incident cache. B5's
    # accepted small metadata already measured absence in precisely this typed base.
    gpin=io.load(A66/'full_shared_warmup_readset.json',pins['full_shared_warmup_readset.json'])['source_descriptor']
    g=io.load(Path(gpin['path']),gpin)
    b=io.load(OVER/'manifest.json','923e4b5d2f8c73d3dc444e173a9d1defeb9ea0b82ba2239a55c2431fbc77cb24')
    orig=io.load(OVER/'input_bindings.json',b['files'][str(OVER/'input_bindings.json')])
    counts=io.load(OVER/'counts.json',b['files'][str(OVER/'counts.json')])
    validated=io.load(CTL/'B5_缺价映射增量中控验收_v1.json','7632029f6dbbc72c6b20f773d11253b7c209adfed768838d5d2b4e7042ea7fa6')
    a=g['bindings']['B_store_manifest']
    assert orig['files'][a['path']]['sha256']==a['sha256']
    assert validated['no_original_buckets_modified'] and validated['ordinary_separation_starts_enforced']
    assert [v['permaticker'] for v in counts['native_histories']]==list(ID_AXIS)
    assert all(v['old_store_rows']==0 and v['no_overlap'] for v in counts['native_histories'])
    assert sum(x['overlay_rows'] for x in counts['native_histories'])==1234 and counts['unresolved_preseparation']==55
    readset=cal['expected_input_readset']
    dense=readset['typed_bucket']['projected_compressed_bytes']
    optional=dense+readset['overlay_ordinary_whole_file_size_upper']+readset['public_roles_whole_file_bytes']
    conservative=readset['calibration_compressed_upper_including_overlay_and_reference']
    c.save('overlay_calibration_read_reduction_candidate.json',dict(
       status='EXACT_FROZEN_OLD_STORE_ABSENCE_EVIDENCE_OPTIONAL_FOR_NEW_CALIBRATION_RELEASE',
       bound_typed_store_manifest=a,certified_old_store_absence=counts['native_histories'],
       proof='B5 counts.json and input_bindings.json already proved zero old typed rows in both exact native classes. The same base store manifest SHA is in G2. A67 also checked current identity for all 64 typed parts; no source data was reopened in this readback.',
       forbidden_preseparation_reads=0,body_read_release_here=False,
       conservative_numeric_byte_envelope=conservative,optional_dense_bucket_and_overlay_only_byte_envelope=optional,
       optional_saves_bytes=conservative-optional,
       conditions=['Future authorization and verified matching frozen base identity, approved B5 exact file and metadata only fallback before opening projected fields.',
                   'Keep both overlay native IDs, all 38 months and all 61 keys per month. Omit 27/30 typed body reads solely for these two IDs under the known-absence proof; full production still retains the complete 64-part plan.',
                   'If the base identity or B5 evidence changes, return to the explicit conservative typed scopes and a new read budget. Never open original pre-separation or old incident cache.']))
    c.save('plan_readback.json',dict(status='PASS_OWNED_PLAN_OFFSETS_PROOF_AND_CROSS_YEAR_SCORING_BINDING',
       pid=os.getpid(),actual_exit=0,checks=dict(checked),calibration_keys=16287,clock_periods=192,
       amount_quote_rows=0,source_footer_reopens=0,overlay_open_count=0,qualification_source_reopens=0,
       calibration_reduction_bytes=conservative-optional,control_reads=bootstrap_reads+io.reads,
       peak_rss_bytes=c.rss(),effects=0,labels=0))
    print(json.dumps(dict(stage='A67_READBACK_PASS',pid=os.getpid(),checks=dict(checked),calibration_lean=optional)),flush=True)

if __name__=='__main__':
    main()
