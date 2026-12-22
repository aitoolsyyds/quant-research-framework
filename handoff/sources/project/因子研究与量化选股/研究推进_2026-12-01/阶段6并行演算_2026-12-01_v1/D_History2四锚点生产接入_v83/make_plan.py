"""Freeze original four-anchor/32 keys and supported History2 inputs. Metadata only."""
from hashlib import sha256
import json
from pathlib import Path

H=Path(__file__).resolve().parent
B=H.parent
CTL=B.parents[1]/'中控/新中控接手_2026-12-01'
D81=B/'D_历史供给依赖门修复_v81'
MEAN='OSAP:2026.10:MeanRankRevGrowth'
RD='OSAP:2026.10:RDAbility'
SOURCES=(MEAN,RD)


def pin(p,expected=None):
    b=p.read_bytes()
    out=dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
    if expected is not None:
        if isinstance(expected,str):
            assert out['sha256']==expected,p
        else:
            assert all(out[k]==v for k,v in expected.items() if k in out),p
    return out,b


def selected(folder,manifest,names,digest):
    p,raw=pin(folder/manifest,digest)
    m=json.loads(raw)
    v=m.get('members',m.get('files'))
    if isinstance(v,list):
        v={(item['relative_path'] if 'relative_path' in item else Path(item['path']).name):item for item in v}
    return p,{name:pin(folder/name,v[name])[0] for name in names}


def main():
    p63,d63=selected(B/'D_四锚点参考节点与资格供给_v63','delivery_manifest.json',('scope/nodes.json',),
              '2e69afd8e3ddb33db3174e232ebb19d255e23cbad3e716dcc5579b68273a7e8a')
    material=json.loads(pin(Path(d63['scope/nodes.json']['path']),d63['scope/nodes.json'])[1])
    p81,service=selected(D81,'delivery_manifest.json',('prepare_provider.py','history_provider.py'),
            'aca987077fe073fd92e57837ff6eccd9f414943d78c42b00cdf454840f80e8f9')
    d81=json.loads(pin(Path(p81['path']),p81)[1])
    input_plan=d81['frozen_D79_plan']
    rawplan=json.loads(pin(Path(input_plan['path']),input_plan)[1])
    roster={a['node']['key']:a for a in rawplan['nodes']}
    assert len(roster)==69
    p68,c68=selected(B/'C_A64历史排名滞后时点修复_v68','delivery_manifest.json',('adapter.py',),
                     'a46304194a3a60a27ae349e47bf43cbf08aa10906be3195af7b4ed5d9c16894c')
    p38,d38=selected(B/'D_历史截面均秩与RD两项共享上下文_v38','delivery_manifest.json',('component.py',),
                   '7285863fd6ba3e89a8ec50c011f67a213fc41a65471ea552357377ab78844a39')
    p24,d24=selected(B/'D_收入研发真实计算runner_v24','code_manifest.json',('predictors.py',),
                   '52976d6479265cb9c7e9e6fa16bf92345523a956e258f683cec30bbdbb1df562')
    rd23=pin(B/'D_收入研发实现数值合同_v23/rd_numeric_policy.py','ebf5f74490fe7a48c87f1cc95757ea044926a1c429329387276f11a33a75bb94')[0]
    p82,q=pin(CTL/'D82实际供给读账与69节点元数据中控独立验收_v1.json')
    d82=json.loads(q)
    assert d82['status']=='PASS_D82_EXACT535_INPUT_READ_LEDGER_AND69_NODE_METADATA_ONLY'
    assert (d82['source_objects'],d82['prepared_bytes'],d82['node_identities_and_cutoffs_checked'])==(535,39140529,69)
    assert d82['historical_field_queries_or_factor_values_accepted'] is False
    c68qa,q=pin(CTL/'C68历史Beta三项独立中控验收_v1.json')
    assert json.loads(q)['implementation_manifest']==p68['sha256']
    anchors={}; keys=[]
    nd={n['key']:n for n in material['nodes']}
    for a,c in material['anchors'].items():
        assert len(c['selected_native_ids'])==4
        records=[e for e in material['edges'] if e['anchor']==a and e['source'] in SOURCES]
        candidates={e['node'] for e in records if e['use']=='C68_TARGET_ARY_CARRIER_MEMBERSHIP'}
        out={e['node'] for e in records if e['use']=='SELECTED_DELAYED_OUTPUT_ROSTER'}
        ranks=[(e['node'],e['lag_node']) for e in records if e['use']=='HISTORICAL_RANK']
        cohorts=[e['node'] for e in records if e['use']=='POSSIBLE_RELEASE_PLUS6_COHORT']
        assert len(candidates)==len(out)==1 and len(ranks)==5 and len(cohorts)==12
        rank_no=[(int(x.split(':')[1][:4]),x.split(':')[1][4:]) for x,l in ranks]
        assert rank_no==[(int(a[:4])-i,a[4:]) for i in range(1,6)]
        assert all(x in roster and l in roster for x,l in ranks) and all(x in roster for x in cohorts)
        assert all(any(u.get('lag_node')==l and u['anchor']==a for u in roster[x]['uses']) for x,l in ranks)
        delay=nd[out.pop()]
        tgt=candidates.pop()
        assert delay['known_at_model']==c['score_at'] and roster[tgt]['node']['date_key']==c['endpoint']
        ids=[f'SHARADAR:{n}' for n in c['selected_native_ids']]
        anchors[a]=dict(target_node=tgt,delayed_node=delay,signal=c['score_at'],output_ids=ids,
                        delayed_eligible_count=c['delayed_eligible_count'],
                        ranks=[dict(rank=r,lag=l) for r,l in ranks],candidate_rd_cohorts=cohorts)
        for sid in ids:
            for src in SOURCES:
                keys.append(dict(period_id=a,source_id=src,security_id=sid,signal_available_at=c['score_at']))
    assert len(keys)==32 and len({(k['period_id'],k['source_id'],k['security_id']) for k in keys})==32
    assert len({k['security_id'] for k in keys})==14
    scope=[rawplan['roster'],*rawplan['references'],*(r for v in rawplan['ordered_tape_parts'].values() for r in v['tapes'].values())]
    assert len({v['path'] for v in scope})==535 and sum(v['bytes'] for v in scope)==39140529
    for v in scope: assert Path(v['path']).stat().st_size==v['bytes']
    result=dict(status='D83_PUBLIC_ONLY_FOUR_ANCHOR_32_KEYS_NOT_REAL_RELEASED',target_keys=keys,anchors=anchors,
      D63_manifest=p63,D63_nodes=d63['scope/nodes.json'],D81_manifest=p81,D82_acceptance=p82,
      C68_manifest=p68,C68_acceptance=c68qa,D38_manifest=p38,D24_code_manifest=p24,
      code=dict(provider=service['history_provider.py'],prepared=service['prepare_provider.py'],orchestrator=c68['adapter.py'],
                context=d38['component.py'],predictors=d24['predictors.py'],rd_policy=rd23),
      prepared_readset=input_plan,prepared_objects=535,prepared_bytes=39140529,caps=rawplan['caps'],
      expected_raw_output_keys=32,source_reference_pool='Full D66 ELIGIBLE per own node. Excluded/qualification-unknown are separately reported.',
      D82_held_history_reference_positions=8610,validated_true_source_absence_proofs=0,
      no_raw_g5_D22_labels_IC_effects=True,real_prepared_payload_opens=0)
    with (H/'history2_plan.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2);f.write('\n')
    print('D83_PLAN',len(anchors),len(keys),len(roster),len(scope),flush=True)


if __name__=='__main__':
    main()
