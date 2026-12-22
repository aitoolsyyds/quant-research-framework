"""Metadata-only exact D77 bucket 44 / 2010 candidate readset."""
from hashlib import sha256
import json
from pathlib import Path

HERE=Path(__file__).resolve().parent
PROJECT=HERE.parents[2]
CTL=PROJECT/'中控/新中控接手_2026-12-01'
NUM=PROJECT/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
QUAL=CTL/'C136全日资格4024日采用索引_v1.json'
ACCEPT=CTL/'D77两桶缓存C89独验中控限定验收_v1.json'
READER=NUM/'D_桶35与44共享价量实际准备_v77/delivery_manifest.json'
CACHE=NUM/'D_其余63桶价量共享缓存准备_v74/bucket_44_input_v1'
CATALOG=NUM/'C_技术265六日两桶校准入口准备_v125/readset.json'


def read(p, expected=None):
    raw=p.read_bytes()
    ref=dict(path=str(p),bytes=len(raw),sha256=sha256(raw).hexdigest())
    if expected is not None and expected!=ref and expected!=ref['sha256']:
        raise ValueError(p.name)
    return ref,json.loads(raw)


def main():
    qa,q=read(QUAL,'0f951c8fc67124b1dd9e6b8717ee7d645c7856f46c58b2d8577e2e659fe61bfd')
    assert q['observations']==4024 and q['technical_component_keys']==3243359220
    ac,c=read(ACCEPT)
    assert c['native_exit']==0 and c['status']=='PASS_D77_C89_PREPARED_CACHE_STRUCTURE_FRAME_HASH_QUALITY_AND_CLOCK'
    dm,d=read(READER)
    refs={Path(x['path']):x for x in d['linked_owned_outputs']}
    parent,meta=read(CACHE/'INPUT_COMPLETE.json',refs[CACHE/'INPUT_COMPLETE.json'])
    idx,n=read(CACHE/'native_index.json',refs[CACHE/'native_index.json'])
    census,ns=read(CACHE/'native_census.json',refs[CACHE/'native_census.json'])
    contract,units=read(CACHE/'input_contract.json',refs[CACHE/'input_contract.json'])
    assert n['accepted_range']==['1997-12-31','2025-12-31'] and not n['native_coverage_unresolved']
    assert n['blocking_input_issues'] is False and not n['duplicate_native_date_rows']
    assert units['base_only'] and units['actual_available_at'] is units['actual_published_at'] is None
    covp,cv=read(CTL/'C125六日两桶已有缓存覆盖中控限定采用_v1.json')
    ev,evidence=read(Path(cv['evidence']['path']),cv['evidence'])
    records=evidence['overlay']['ordinary_active_catalog_records']
    assert evidence['overlay']['namespace1_scope_compatible_by_authoritative_closed_catalog'] and {x['bucket'] for x in records}=={27,30}
    assert all(x['ordinary_first']>'2010-12-31' and x['bucket']!=44 for x in records)
    y=q['years']['2010']
    qi,year=read(Path(y['index']['path']),y['index'])
    qcommit,_=read(Path(y['commit']['path']),y['commit'])
    catref,t=read(CATALOG,'2f607ebe12412ed2e4240faf5228d61489003893026bb2daf4ea32fa0c8ad5d0')
    assert len(t['sources'])==265 and sum(len(s['components']) for s in t['sources'])==316
    axis=t['calendar']
    assert year['appointments'][0]['observation_session']=='2010-01-04' and year['appointments'][-1]['observation_session']=='2010-12-31'
    assert len(year['appointments'])==252
    names={x['native'] for x in ns['rows']}
    assert len(names)==309 and all(id0%64==44 for id0 in names)
    frames=[f for v in n['observations'].values() for f in v['windows'] if f['day_start']<='2010-12-31']
    needed={f['path'] for f in frames}
    parts=[x['facts'] for x in meta['source_groups'] if x['facts']['path'] in needed]
    part_commits=[x['commit'] for x in meta['source_groups'] if x['facts']['path'] in needed]
    assert len(parts)==10 and len(frames)==1880 and sum(x['bytes'] for x in parts)==45300050
    assert all(Path(x['path']).stat().st_size==x['bytes'] and refs[Path(x['path'])]==x for x in parts)
    body=[y['array'],*parts]
    cost=sum(x['bytes'] for x in body)
    doc=dict(status='METADATA_CANDIDATE_NOT_REGISTERED_FOR_REAL_PRICE',year='2010',bucket=44,days=252,
      scope='All eligible C136 rows for bucket 44, full 265-source/316-component output',
      definitions=265,components=316, full_study_observations=4024,full_study_components=q['technical_component_keys'],
      fixed_seeds={'stc':'1997-12-31','ordinary':'2018-01-02'},warmup_bound=['1997-12-31','2010-12-31'],
      expected_bucket_keys=None, expected_bucket_keys_rule='sum C136 eligible, native_id mod 64=44 ×316; annual NPZ not yet opened',
      candidate_axis_members=309,natives_with_pre2011_date_frame_spans=188, candidate_frame_ceiling=1880,
      input_controls=[qa,ac,dm,parent,idx,census,contract,covp,ev,qi,qcommit,catref,axis,*part_commits],
      native_index=idx,census=census,qual_index=qi,qual_npz=y['array'],calendar=axis,parts=parts,
      exact_body_file_upper_bytes=cost,whole_2010_prior_seed_REMAINDER_SCOPE='76 fixed recursive routes are structurally preseed; preserve no STC left-fill',
      raw_archive_reads=0,planned_additional_market_materialization=False,body_reads_this_step=0,formula_calls=0,effects=False,
      gaps=['Frozen 2010 mask must be opened and joined against the cache census in the first authorized run. A qualified absent native must not be silently excluded.',
        'Production requires central adoption of closed-overlay metadata for this exact wider native universe and year.',
        'Need independently prepared B numeric expectations, full batch runtime and disk budgets before registering real work.'])
    p=HERE/'first_bucket_2010_44_meta.json'
    with p.open('x') as f:
        json.dump(doc,f,ensure_ascii=False,indent=2);f.write('\n')
    print({k:doc[k] for k in ('year','bucket','days','candidate_axis_members','candidate_frame_ceiling','exact_body_file_upper_bytes','expected_bucket_keys')})
    print('carrier body bytes',sum(p['bytes'] for p in parts),'2010 mask body bytes',y['array']['bytes'])


if __name__=='__main__':
    main()
