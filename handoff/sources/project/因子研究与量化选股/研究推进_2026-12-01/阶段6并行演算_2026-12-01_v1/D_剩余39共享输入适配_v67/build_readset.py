"""Bind the staged input plan. Reads only registered metadata and file stats."""
from collections import Counter
import hashlib
import json
from pathlib import Path
import os
import resource
import sys

H=Path(__file__).resolve().parent
BASE=H.parent
CTL=BASE.parents[1]/'中控/新中控接手_2026-12-01'
D62=BASE/'D_剩余39真实供给与共享读集_v62'
D63=BASE/'D_四锚点参考节点与资格供给_v63'
D66=BASE/'D_四锚点109日资格名册恢复_v66'
A73=BASE/'A_首完整桶年共享输入与薄接入_v73'
D22=BASE/'D_收入研发共享输入_v22'
D28=BASE/'D_Beta尾部内存与投影续接_v28/actual_handoff_v2'
CONTROL={}
MIB=1<<20
FIXED={
    D62/'delivery_manifest.json':'48974149b3394c8a7300c8c8a97d72c3ea29ce9f33f851acf16bbb6b1d331bed',
    D63/'delivery_manifest.json':'2e69afd8e3ddb33db3174e232ebb19d255e23cbad3e716dcc5579b68273a7e8a',
    D66/'delivery_manifest.json':'6935a668b88c90ce0305384f4613582ead886bc33e3547ad3e9477895c31b489',
    A73/'INPUT_DATA_MANIFEST.json':'8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29',
    D28/'manifest.json':'9c8a3bf2c661652a88e33b9c279f9ba98e692e172d5830bb6b43e7d4878930f1',
}


def sha(raw):return hashlib.sha256(raw).hexdigest()


def inspect_stat(path):
    s=path.stat()
    return [s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns]


def pin_metadata(path, expected):
    path=Path(path)
    if str(path) in CONTROL:
        raise ValueError('control already read')
    st=inspect_stat(path)
    cap=64*MIB-sum(v['bytes'] for v in CONTROL.values())
    if st[2]>cap:
        raise ValueError('control cap')
    raw=path.read_bytes()
    h=sha(raw)
    if expected and expected!=h or inspect_stat(path)!=st or len(raw)!=st[2]:
        raise ValueError(f'pin or stat changed: {path}')
    CONTROL[str(path)]=dict(path=str(path),sha256=h,bytes=len(raw))
    return raw


def read(path, expected=None):
    return json.loads(pin_metadata(path,expected or FIXED.get(path)))


def stat_only(item):
    p=Path(item['path'])
    st=inspect_stat(p)
    if st[2]!=item['bytes'] or ('mtime_ns' in item and item['mtime_ns']!=st[3]):
        raise ValueError(f'prepared stat changed: {p}')
    return {**item,'stat':st}


def source_plan():
    m62=read(D62/'delivery_manifest.json')
    m63=read(D63/'delivery_manifest.json')
    m66=read(D66/'delivery_manifest.json')
    accepted=read(CTL/'D66完整资格名单中控独立限定验收_v1.json')
    adopted=read(CTL/'A73冻结输入读集核对与B65独验放行_v1.json')
    a73=read(A73/'INPUT_DATA_MANIFEST.json')
    assert accepted['dates']==109 and accepted['candidate_slots']==2294668
    assert adopted['manifest_sha256']==FIXED[A73/'INPUT_DATA_MANIFEST.json']
    complete=read(A73/'bucket08_input_v1/INPUT_COMPLETE.json',a73['input_complete']['sha256'])
    quote=read(D62/'run/shared_quote_readset.json',m62['files']['run/shared_quote_readset.json']['sha256'])
    roles=read(D62/'run/source_roles_windows.json',m62['files']['run/source_roles_windows.json']['sha256'])
    windows=read(D63/'scope/nodes.json',m63['members']['scope/nodes.json']['sha256'])
    d63_refs=read(D63/'scope/prepared_readset.json',m63['members']['scope/prepared_readset.json']['sha256'])
    ary=read(D62/'run/existing_reference_readsets.json',
             m62['files']['run/existing_reference_readsets.json']['sha256'])['G5_ARY_superset_existing_projection']
    a73facts=[stat_only(x['facts']) for x in complete['source_groups']]
    assert sum(x['rows'] for x in complete['source_groups'])==complete['observations']==790079
    assert len(a73facts)==13 and all(x['sha256'] in {p['sha256'] for p in a73['files']} for x in a73facts)
    m28=read(D28/'manifest.json')
    qa=read(D28/'qa_interface.json',next(x['sha256'] for x in m28['files'] if x['path'].endswith('/qa_interface.json')))
    tail=[dict(stat_only(t['values']),months=t['months']) for t in qa['tail']]
    assert sum(len(v['months']) for v in tail)==277
    d22=read(D22/'cache_files.json')
    role_entry=read(D22/'active_entry.json')
    finance_cache=[stat_only(x) for x in d22['files']
                   if Path(x['path']).parent.name in ('facts','quality')]
    pool=read(D22/'active_qualification_pool.json')['months']
    declared=sorted(n['key'].split(':')[-1] for n in windows['nodes'] if n['key'].startswith('HISTORY:'))
    g5=dict(readset=D62.joinpath('run/existing_reference_readsets.json').as_posix(),
            current_uncovered_history_months=sorted(set(declared)-set(pool)),
            only_candidate_overlap=sorted(set(declared)&set(pool)),
            requested_numeric_fields=['revenue','revenueusd','rnd'],
            dimensions=['ARY'], quality_for_each=['parse_enum','domain_enum'],
            model_clock='strict next XNAS close per filing and own evidence asof; preserve unknown newer versions',
            G5_v21_compressed_floor=ary['footer_totals_from_pinned_v21']['facts_compressed']
               +ary['footer_totals_from_pinned_v21']['quality_compressed'],
            G5_v21_columns={'facts':ary['facts_columns'],'quality':ary['quality_columns']},
            G5_v21_rows_per_lane=3240442,G5_v21_files_per_lane=177,G5_v21_groups_per_lane=528,
            cache_overlap_candidates=finance_cache, mandatory_identity_overlay=stat_only(role_entry['mandatory_overlay']),
            currently_blocked='No accepted per-node native ARY availability/identity/source completeness for missing months. D60 four-anchors fiscal pilot scope is not this full cohort. New exact G5 physical ranges plus missing entity/currency/notice evidence and source budget needed before that projection.')
    rest=[]
    rejected=0
    for p in quote['physical_parts']:
        if p['pin']['bucket']==8:
            continue
        source=Path(p['pin']['path'])
        assert inspect_stat(source)==p['source_identity']['before_after_stat']
        groups=[]
        for g in p['groups']:
            if g['date_max']<'1997-12-31' or g['date_min']>'2025-12-31':
                rejected+=1
                continue
            groups.append(g)
        rest.append(dict(p,groups=groups,
            body_bytes=sum(hi-lo for g in groups for lo,hi,_ in g['chunks'].values()),
            footer_bytes=p['source_identity']['footer_span']['bytes']+12))
    from_a73=sum(x['bytes'] for x in a73facts)
    body=sum(r['body_bytes'] for r in rest)
    footer=sum(r['footer_bytes'] for r in rest)
    out=dict(status='D67_REAL_INPUTS_STAGED_NOT_RELEASED',counts=dict(sources=39,pilot_keys=624,
        quote_files=63,quote_groups=sum(len(x['groups']) for x in rest),
        date_stat_disjoint_groups=rejected,bucket08_observations=790079),
        limits=dict(control=64*MIB,rss=1024*MIB,per_bucket_output=32*MIB,threads=2),
        pins=dict(nodes=CONTROL[str(D63/'scope/nodes.json')],
                  roles=CONTROL[str(D62/'run/source_roles_windows.json')],
                  shared_ranges=CONTROL[str(D62/'run/shared_quote_readset.json')]),
        roster=stat_only(m66['linked_producer_outputs']['rosters.npz']),
        XNAS_calendar=stat_only(d63_refs['files_once']['calendar']),
        stage1_market=dict(A73_input_manifest=CONTROL[str(A73/'INPUT_DATA_MANIFEST.json')],
            bucket08_cache=a73facts,bucket08_cache_encoded_bytes=from_a73,bucket08_original_reads=0,
            bucket08_scope='354 canonical candidates (348 observed), own date range 19971231-20251231; covers quotes within proven census. No implication of full-market coverage outside these candidate IDs.',
            original_quote_columns=quote['columns'],original_quote_parts=rest,original_quote_body_bytes=body,
            original_quote_footer_header_bytes=footer,
            source_view_required='No current date/native disjointness beyond D62 wide statistics. Daily/age/reference union requires varying historical natives, so no rank-pool cherry pick. Filter locally after guarded projected RG.',
            quote_overlay='G2 quarantine and verified B5 ordinary-only overlay stay separate; base-only namespace proof cannot assert no observation for overlay-dependent scopes.',
            roles='Daily split-adjusted stock.close; isolated normalized raw OHLCV and actual NULL. V16 monthly last observed lane and strict calendar-final lane distinct. Monthly split volume strict session coverage.',
            no_possible_sum_over_candidates=True),
        stage2_history=g5,
        stage3_beta=dict(legacy_reference_value_parts=tail,legacy_reference_values_bytes=sum(p['bytes'] for p in tail),
            legacy_full_native=16969,legacy_target_end='202012',candidate_market_months=337,
            extension='202101..202512 requires own full historical native eligibility/census proof before month-tail. Prior observed session required across 202012/202101 seam. A73 canonical alone cannot certify noncandidate Beta classes.',
            lower_order_statistic='Native V2 uses lower 5% and inclusive tail, then existing finite-domain policy. Plan makes no new tail values.',
            flags={'FF3':False,'RF':False,'target_selected_pool':False}),
        preparation_order=['qualification index once','guarded per-bucket quote tapes once','ARY three-field coverage or held',
            'existing native market input proof and extension','624 typed request input packets; no factor execution'])
    assert (body,footer)==(1525232845,1378863) and from_a73>0
    for p in (
        BASE/'A_正式月度61网格与列式原型_v66/local_io.py',
        BASE/'A_MONTH61校准输入物化_v68/projection_domain.py',
        BASE/'A_市场历史共享输入_v16/input_kernel.py',
        BASE/'D_财报原生版本证据修复_v60/native_supply.py',
        BASE/'D_财报非依赖通知解除修复_v51/adapter.py',
        BASE/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py',
    ):
        pin_metadata(p,None)
    out['public_code_pins']={Path(p).name:CONTROL[str(p)] for p in (
        BASE/'A_正式月度61网格与列式原型_v66/local_io.py',
        BASE/'A_市场历史共享输入_v16/input_kernel.py',
        BASE/'D_财报原生版本证据修复_v60/native_supply.py',
        BASE/'D_财报非依赖通知解除修复_v51/adapter.py',
        BASE/'D_市场共享投影与消费runner_v26/beta_v2_preparation_v1/native_policy.py',
    )}
    return out,roles,windows


def main():
    out,_,_=source_plan()
    meta=dict(pid=os.getpid(),status='METADATA_AND_STAT_ONLY_REAL_INPUT_BODY_ZERO',
        controls=CONTROL,control_bytes=sum(v['bytes'] for v in CONTROL.values()),source_footer_bytes=0,
        qualified_body_reads=0,quote_body_reads=0,fiscal_body_reads=0,factor_calls=0,
        rss_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin' else 1024))
    for name,value in [('readset.json',out),('metadata_receipt.json',meta)]:
        with (H/name).open('x') as f:
            json.dump(value,f,ensure_ascii=False,separators=(',',':'));f.write('\n')
    print(json.dumps(dict(pid=meta['pid'],control_bytes=meta['control_bytes'],
        output=out['counts'],body=out['stage1_market']['original_quote_body_bytes'],
        footer=out['stage1_market']['original_quote_footer_header_bytes'],
        A73_prepared=out['stage1_market']['bucket08_cache_encoded_bytes'],
        ars_unknown=len(out['stage2_history']['current_uncovered_history_months'])),ensure_ascii=False),flush=True)


if __name__=='__main__':
    main()
