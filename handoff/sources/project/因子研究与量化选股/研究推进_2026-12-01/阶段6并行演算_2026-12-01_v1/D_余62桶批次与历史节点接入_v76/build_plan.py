"""Only metadata reads and stat. Generate reusable D74 launch arguments and history read scope."""
import hashlib
import json
from pathlib import Path
import shutil
from collections import Counter

H=Path(__file__).resolve().parent
BASE=H.parent
ROOT=BASE.parents[2]
CTL=BASE.parents[1]/'中控/新中控接手_2026-12-01'
D74=BASE/'D_其余63桶价量共享缓存准备_v74'
D75=BASE/'D_桶00全价量缓存实际准备_v75'
D68=BASE/'D_历史收入研发ARY共享准备_v68'
D73=BASE/'D_历史ARY剩余174分片输入_v73'
EXCLUDED={0,8}
OVERLAY_BUCKETS={27,30}


def json_bytes(j):
    return json.dumps(j,sort_keys=True,ensure_ascii=False,separators=(',',':')).encode()


def verify_metadata(p,expected=None):
    raw=p.read_bytes()
    pin=dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
    if expected:
        assert pin['sha256']==expected,p
    return raw,pin


def get(p,expected=None):
    raw,pin=verify_metadata(p,expected)
    return json.loads(raw),pin


def save(name,value):
    with (H/name).open('x') as f:
        json.dump(value,f,ensure_ascii=False,indent=2)
        f.write('\n')


def identity(p):
    st=p.stat()
    return [st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns]


def launch(p,d74_pin,mplan,caps):
    return dict(status='D74_EXACT_ONE_BUCKET_BASE_INPUT_RELEASED',manifest_sha256=d74_pin['sha256'],
        market_plan_sha256=mplan['sha256'],bucket=p['bucket'],output_child=p['output_child'],
        part_sha256=p['part_sha256'],source_body_bytes=p['body_bytes'],source_footer_bytes=p['footer_bytes'],
        caps=caps,parallel_workers_max=2,factor_label_effect_authorized=False)


def market():
    fm,d74_pin=get(D74/'delivery_manifest.json','720f33dca171cbe16ec2f897dab9f4fe2b71400ba5c878dd4884ad5a40cd07dc')
    plan,mplan=get(D74/'market_plan.json','111b4fd18f5ef677801f89cdfb62145d914f58a069ecd826e26e2de3a28eb848')
    assert fm['members']['market_plan.json']==mplan
    ready,old=get(D75/'DATA_READY.json')
    receipt,d75_pin=get(D75/'delivery_manifest.json','03fbedbebb7cc4005c720673a7a2aaaea60013d3cb679e7e0a76826ec326c813')
    assert ready['manifest']==d75_pin and ready['rows']==704361 and receipt['independent_QA_passed'] is False
    assert plan['bucket08_reuse']['manifest']['sha256']=='8305bca727f68bd519950a100f3601ee13b194d96ebf789beb1898094bbb1e29'
    readset,_=get(Path(plan['d62_readset']['path']),plan['d62_readset']['sha256'])
    source_by={v['pin']['bucket']:v for v in readset['physical_parts']}
    eligible=set(range(64))-EXCLUDED
    caps=plan['resource_caps']
    free=shutil.disk_usage(D74).free
    worst_remaining=62*caps['output_bytes']
    assert free>=caps['disk_reserve_bytes']+worst_remaining
    per={}
    py=ROOT/'.venv-qlib/bin/python'
    for b in sorted(eligible):
        target=plan['buckets'][str(b)]
        src=source_by[b]
        assert hashlib.sha256(json_bytes(src)).hexdigest()==target['part_sha256']
        assert identity(Path(target['path']))==target['source_stat']
        assert list(src['source_identity']['before_after_stat'])==target['source_stat']
        assert not (D74/target['output_child']).exists() and not (D74/target['output_child']).is_symlink()
        assert all(set(g['chunks'])==set(plan['columns']) for g in src['groups'])
        assert sum(g['rows'] for g in src['groups'])==target['physical_rows']
        assert sum(hi-lo for g in src['groups'] for lo,hi,_ in g['chunks'].values())==target['body_bytes']
        assert src['source_identity']['footer_span']['bytes']+12==target['footer_bytes']
        per[b]=dict(target,candidate_count=len(target['candidate_ids']),ever_qualified_count=len(target['ever_qualified_ids']),
            release_proposed_fields=launch(target,d74_pin,mplan,caps),
            command_argv=[str(py),'-B','-u',str(D74/'prepare_bucket.py'),'--bucket',str(b),
                          '--release','<controller receipt absolute path>','--release-sha256','<actual receipt SHA-256>'],
            D74_output_path=str(D74/target['output_child']),ordinary_overlay_namespace2_bound=False,
            A80_ordinary_overlay_consumer_dependency=(b in OVERLAY_BUCKETS))
    by_size=sorted(per,key=lambda i:(per[i]['body_bytes'],i))
    first=(by_size[-1],by_size[0])
    remaining=[i for i in by_size if i not in first]
    pairs=[first,*zip(remaining[30:][::-1],remaining[:30],strict=True)]
    assert len(pairs)==31 and {n for pair in pairs for n in pair}==eligible
    wave=[]
    for order,bb in enumerate(pairs,1):
        a,c=(per[n] for n in bb)
        assert not all(n in OVERLAY_BUCKETS for n in bb) or order!=1
        assert not(set(a['candidate_ids'])&set(c['candidate_ids']))
        wave.append(dict(wave=order,buckets=list(bb),source_body_bytes=a['body_bytes']+c['body_bytes'],
          source_footer_bytes=a['footer_bytes']+c['footer_bytes'],source_RGs=a['row_groups']+c['row_groups'],
          canonical_candidates=a['candidate_count']+c['candidate_count'],ever_eligible_candidates=a['ever_qualified_count']+c['ever_qualified_count']))
    totals={k:sum(r[k] for r in per.values()) for k in ('body_bytes','footer_bytes','row_groups','physical_rows','candidate_count','ever_qualified_count')}
    assert (totals['body_bytes'],totals['footer_bytes'],totals['row_groups'],totals['physical_rows'])==(
              1500731007,1356000,706,44092867)
    save('market_62_schedule.json',dict(status='D76_PROPOSAL_METADATA_ONLY_NOT_RELEASED',D74_manifest=d74_pin,D74_plan=mplan,
      excluded_no_reread={'0':old,'8':plan['bucket08_reuse']['manifest']},
      selection='First heaviest and lightest compressed scope, then pair descending high with ascending low. Each wave states current candidate and historical-ever-qualified coverage counts, not an output sample.',
      bucket_schedules=per,waves=wave,exact_totals=totals,caps=caps,max_actual_processes=2,
      free_bytes_at_preflight=free,max_new_retained_output_bytes=worst_remaining,reserve_after_all_at_caps=free-worst_remaining,
      retry='Use exactly one D74 producer attempt per new output. Recover retained commits before deciding on any unread source. Do not restart spent rows or create a duplicate cache.',
      A80_contract=f'{D74}/prepared_contract.json',counts_predict_provider_observations=False,actual_source_open_count=0))
    first_scope=[]
    for b in first:
        r=per[b]
        first_scope.append(dict(r,exact_frozen_source_part=source_by[b]))
    save('first_pair_preflight.json',dict(status='D76_FIRST_PAIR_EXACT_SCOPE_CHECKED_WAIT_CONTROLLER_RELEASE',
          authorization_created=False,execution_started=False,D74_manifest=d74_pin,plan=mplan,columns=plan['columns'],
          earliest_date=plan['date_bounds'][0],latest_date=plan['date_bounds'][1],first_pair=first_scope,combined=wave[0]))
    return first,totals


def history():
    _,control=get(CTL/'D73全177财报窄输入三路结构质量中控独立验收_v1.json')
    m,manifest=get(D73/'delivery_manifest.json','1d32672a2535e96ed54dfb16188cdba7bda7c1df3a9b9a5250a0f6b0a1d28b37')
    p=D73/'prepared_177_index.json'
    idx,ip=get(p,m['members'][p.name]['sha256'])
    assert idx['retained_tape_rows']==180986
    parts=idx['parts']
    assert len(parts)==len(idx['ordered_part_ids'])==177 and set(parts)==set(idx['ordered_part_ids'])
    grouped={}
    tape_pins=set()
    for name in ('facts','quality','keys'):
        group=[parts[n]['tapes'][name] for n in idx['ordered_part_ids']]
        assert all(Path(a['path']).stat().st_size==a['bytes'] for a in group)
        assert not tape_pins.intersection(p['path'] for p in group)
        tape_pins.update(a['path'] for a in group)
        grouped[name]=dict(files=len(group),encoded_bytes=sum(a['bytes'] for a in group))
    assert len(tape_pins)==531
    tapes=sum(r['encoded_bytes'] for r in grouped.values())
    refs,pr=get(D68/'projection_plan.json')
    nodes,np=get(D68/'node_contract.json')
    reuse,rp=get(D68/'reuse_certificate.json')
    d67,d67pin=get(BASE/'D_剩余39共享输入适配_v67/readset.json','4913caad101b4bc70a7aa23bfdee6a3101b91de1442c5cd0bfbd1a2ebe2673af')
    roster=d67['roster']
    bound_refs=refs['source_reference_metadata_pins']
    assert all(Path(p['path']).stat().st_size==p['bytes'] for p in [*bound_refs,roster])
    total=tapes+sum(p['bytes'] for p in bound_refs)+roster['bytes']
    overlap=Counter(n['D22_1_coverage_state'] for n in nodes['nodes'])
    assert len(nodes['nodes'])==69 and total==39140529
    dep={}
    _, roster_qa=get(CTL/'D66完整资格名单中控独立限定验收_v1.json')
    for rel in ('D_财报四锚点真实键恢复_v55/run_keys_v2.py','D_财报162四锚点计算接入_v59/runner.py',
                'D_历史收入研发ARY共享准备_v68/history_inputs.py','D_财报原生版本证据修复_v60/native_supply.py',
                'D_财报非依赖通知解除修复_v51/adapter.py','D_财报四锚点事实质量物化_v57/materialize.py'):
        _,dep[rel]=verify_metadata(BASE/rel)
    save('history_69_static_read_scope.json',dict(status='D76_INPUT_PROVIDER_PLAN_ONLY_REAL_VALUES_NOT_OPENED',
      D73_acceptance=control,D73_manifest=manifest,ordinal_ordered_177_index=ip,proposed_tape_open_once=grouped,
      tape_encoded_bytes=tapes,D68_projection_metadata=pr,exact_reference_objects_once=bound_refs,D66_roster=roster,
      D66_roster_readset_binding=d67pin,D66_independent_acceptance=roster_qa,source_body_or_footer_bytes=0,
      proposed_exact_prepared_plus_references_and_roster_bytes=total,metadata_and_output_separate=True,
      D68_node_contract=np,overlap_reuse_certificate=rp,nodes_total=69,overlap_state_counts=overlap,
      node_use_counts=Counter(u['use'] for n in nodes['nodes'] for u in n['uses']),
      existing_code_pins=dep,optional_D22_overlap_comparison_in_current_budget=False,
      note='Primary D73 path uses zero old D22 payload. Any optional 18-node comparison is explicitly bounded later.'))
    return tapes,total


if __name__=='__main__':
    first,totals=market()
    tapes,total=history()
    print('D76_METADATA_ONLY',first,totals,'prepared_history_bytes',tapes,total,flush=True)
