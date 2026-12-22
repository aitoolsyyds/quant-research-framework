"""Freeze exact full-pool coordinate/prepared readsets without reading fiscal payload."""
from collections import Counter
from datetime import datetime,timedelta
import hashlib
import io
import json
from pathlib import Path

import numpy as np

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
D89=B/'D_财报162正式计算扩展排程_v89'
D91=B/'D_财报162共享输入余174分片_v91'
D90=B/'D_财报162共享输入首三分片_v90'
D60=B/'D_财报原生版本证据修复_v60'
D51=B/'D_财报非依赖通知解除修复_v51'
A66=B/'A_正式月度61网格与列式原型_v66'
PINS={}


def raw(path,source=None):
    b=path.read_bytes()
    now=dict(path=str(path),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
    if source:
        assert (source==now['sha256'] if isinstance(source,str) else all(source[k]==now[k] for k in now))
    PINS[str(path)]=now
    return b


def obj(path,source=None):
    return json.loads(raw(path,source))


def write(name,o):
    with (H/name).open('x') as f:json.dump(o,f,ensure_ascii=False,indent=2);f.write('\n')


def main():
    frozen=obj(D91/'delivery_manifest.json','2de271d2d1eaa67994ee995de60cab979e1b13248646ccab96253f66d5d7d76e')
    ready=obj(D91/'DATA_READY.json','65e01595fbcd07060a1a83c83231d029b40cda6bb671cdcf819d96c7b03ff953')
    older=obj(D90/'delivery_manifest.json','df1d29de50f2f033615fb0c3f0f2a73d8db0a24a802bb5fff56ceb4fbc96514d')
    pidx=D91/'run_v1/combined_177_index.json'
    idx=obj(pidx,ready['combined_index'])
    assert ready['manifest']==PINS[str(D91/'delivery_manifest.json')]
    assert idx['status']=='COMPLETE_TYPED_PREPARATION_PREFIX_AND_REMAINDER_PENDING_INDEPENDENT_QA'
    assert idx['total_physical_parts']==len(idx['ordered_parts'])==177 and idx['retained_total']==874071
    assert idx['qualification_asserted'] is idx['report_catalog_complete'] is False
    assert idx['reference_snapshot']==older['members']['run_v1/reference_snapshot.json.gz']
    assert (Path(idx['reference_snapshot']['path']).stat().st_size==idx['reference_snapshot']['bytes'])
    parts=[]
    field_bytes=Counter()
    for i,r in enumerate(idx['ordered_parts']):
        c=r['commit']
        p=Path(c['path'])
        m=older if i<3 else frozen
        root=D90 if i<3 else D91
        assert c==m['members'][str(p.relative_to(root))]
        cm=obj(p,c)
        assert r['ordinal_range']==cm['ordinal_range'] and r['rows']==cm['counts']['retained']
        files={}
        for role,v in cm['files'].items():
            q=Path(v['path'])
            exact={k:v[k] for k in ('path','bytes','sha256')}
            assert exact==m['members'][str(q.relative_to(root))] and q.stat().st_size==v['bytes']
            field_bytes[role]+=v['bytes']
            files[role]=exact
        parts.append(dict(part_id=cm['part_id'],physical_ordinal_range=cm['ordinal_range'],rows=r['rows'],
                          commit=c,files=files))
    assert len({v['path'] for p in parts for v in p['files'].values()})==708
    a=obj(A66/'delivery_manifest.json','ea8acad0e6ca15c2c8b1875cc475408ab9f04a1b45f2241a1be70dae57d05b28')
    loc={p['relative_path']:p for p in a['files']}
    ax=A66/'eligibility_axes.npz'
    raw_ax=raw(ax,loc[ax.name])
    with np.load(io.BytesIO(raw_ax),allow_pickle=False) as q:
        ids=q['ids']; dates=q['periods'].tolist()
        i=dates.index('202012')
        assert ids.ndim==1 and ids.dtype.kind in 'iu' and len(set(ids))==len(ids)>2590
        def axis(key):
            return np.unpackbits(q[key][i],bitorder='little')[:len(ids)].astype(bool)
        nth=axis('next_session_eligible')
        end=axis('month_end_eligible')
        unknown=axis('next_session_unknown')
        nxt=sorted(map(int,ids[nth]))
        pre=sorted(map(int,ids[end]))
        assert (len(nxt),len(pre),int(unknown.sum()),int((nth&unknown).sum()))==(2590,2590,406,0)
    grid=obj(A66/'qualification_grid.json',loc['qualification_grid.json'])
    row=next(p for p in grid['periods'] if p['period']=='202012')
    assert row['next_session']['eligible']==len(nxt) and row['next_session']['unknown']==int(unknown.sum())
    score=datetime.fromisoformat(row['stored_delayed_key_clock'])
    source_cut=datetime.fromisoformat(row['B53_like_score_at'])
    assert score.isoformat()=='2021-01-04T21:00:01+00:00' and score-source_cut==timedelta(seconds=1)
    assert int((nth&~end).sum())==int((end&~nth).sum())==2
    b89=obj(D89/'delivery_manifest.json','57f054f90446f8c654d6f11fcab0ab2a3dd1dda309695da76666e20e4a9342e5')
    specs=obj(D89/'fiscal162_sources.json',b89['members']['fiscal162_sources.json'])
    group=[p for p in specs['all_162_individual_rows'] if p['first_batch_candidate']]
    assert len(group)==28 and all(p['dimensions']==['ARY'] for p in group)
    ns=[f'SHARADAR:{i}' for i in nxt]
    sid=[r['source_id'] for r in group]
    assert len(set(sid))==28 and not set(sid)&set(specs['skipped_six_unchanged'])
    fields=sorted({f for r in group for f in r['effective_numeric_fields']+r['additional_validated_preparation_fields']})
    assert len(fields)==15 and all(r['output_unit']=='DIMENSIONLESS_REPORTED_PERIOD_NATIVE_RATIO' for r in group)
    code={}
    for root,digest,names in (
        (D60,'9d2ff29b653065de1d8c09c3df61c13d3ae9b62b55dabe78a908ea7c60e2aa66',
         ('runner.py','bridge.py','native_supply.py')),
        (D51,'6be28f7cbae737c796087a6bcba12cb466a47199b9739b1861878679f7517f98',('adapter.py',)),
        (B/'D_财报162跨日期人工输入适配_v49','355de1f9b00d575198498d73c26651c7249cbf89c2dd0649aaa83f24bdc872bd',
         ('adapter.py','input_code_evidence.json'))):
        m=obj(root/'delivery_manifest.json',digest)
        for name in names:
            pp=next(q for q in m['files'] if q['path']==str(root/name))
            raw(root/name,pp);code[str(root/name)]=PINS[str(root/name)]
    fixed_priors=[x for x in (107345,108317,108939,108994) if x in nxt]
    changes=dict(added=sorted(set(nxt)-set(pre)),removed=sorted(set(pre)-set(nxt)))
    outside_fixed=set(fixed_priors)|set(changes['added'])
    # Independent QA chooses ranks of SHA256, with no selected financial results.
    salted=lambda i:hashlib.sha256(f'D92-FISCAL28-202012-PREDECLARED-V1|{i}'.encode()).hexdigest()
    fixed_hash=sorted((x for x in nxt if x not in outside_fixed),key=salted)[:12]
    sample=sorted(outside_fixed|set(fixed_hash))
    assert len(sample)==len(set(sample)) and set(sample)<=set(nxt)
    plan=dict(status='PUBLIC_METADATA_PLAN_REAL_CALCULATION_NOT_RELEASED',period='202012',
        decision_at=score.isoformat(),source_filing_cut_definition='D60 per-field AR next XNAS close <= decision; model anchors as source.',
        count=2590,expected_keys=72520,targets=ns,sources=sid,operator_cards=group,numeric_fields=fields,
        eligibility_axis=PINS[str(ax)],qualification_grid=PINS[str(A66/'qualification_grid.json')],
        qualification_clock='A66 next_session_eligible only; 2021-01-04 next XNAS close plus 1 second.',
        eligible_membership_changes=changes,untested_qualification_unknown=406,source_efficacy=False,
        d91_index=ready['combined_index'],frozen_code_entry_pins=code,reference_snapshot=idx['reference_snapshot'],
        prepared_reads=dict(parts=parts,max_files=709,files_by_role=dict(field_bytes),
              full_prepared_file_bytes=sum(field_bytes.values())+idx['reference_snapshot']['bytes'],
              original_table_opens=0,first3_original_reopens=0,read_and_hash_same_buffer_once=True),
        prospective_caps=dict(rss_bytes=2<<30,threads=2,output_bytes=256<<20,control_bytes=64<<20,
            disk_reserve_bytes=8<<30,wall_observe_seconds=900),
        scope_limits=['D91 payload unopened in D92. There is no implied complete report catalog.',
                      'No exact source absence proof, issuer substitution, qualification by estimates, or actual timestamps.',
                      'No post-outcome sampling, labels or effectiveness; formulas from existing frozen modules.'])
    write('execution_plan.json',plan)
    write('sample_preregistration.json',dict(status='FROZEN_BEFORE_REAL_OUTCOMES',period=plan['period'],signal_at=plan['decision_at'],
      selectors=dict(pilot_intersection=fixed_priors,membership_moves_in=changes['added'],
                     month_end_removed_not_output=changes['removed'],sha256_seed='D92-FISCAL28-202012-PREDECLARED-V1',
                     twelve_hashed_native_ids=fixed_hash),sample_native_ids=sample,all_28_sources=sid,
      required_keys=len(sample)*28,accepted_prior_fixed_only_after_equivalent_vintage_and_clock_proof=True,
      no_replace_on_HELD_NULL=True,independent_oracle_owner='Separate controller assignment; this package pins sample only.'))
    write('metadata_receipt.json',dict(pins=PINS,control_bytes=sum(x['bytes'] for x in PINS.values()),
          no_prepared_financial_payload_opens=True,financial_formula_calls=0,qualification_only_axis_decoded=True))
    print('D92_METADATA_PASS',len(nxt),len(sid),len(sample),plan['prepared_reads']['full_prepared_file_bytes'],flush=True)


if __name__=='__main__':
    main()
