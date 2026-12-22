"""Freeze the candidate's first real scope without reading financial inputs."""
from hashlib import sha256
import json
from pathlib import Path

from adapter import HERE, READY_SHA, VALIDATION, VERSION, WITNESS, require
from entry import LEGACY

C=VALIDATION/'history2_reference_v1'
OLD=C/'serialization_repair_v3/actual_201001_retry/EXPECTED_READY.json'


def read(p, pinned=None):
    b=p.read_bytes()
    ref=dict(path=str(p),bytes=len(b),sha256=sha256(b).hexdigest())
    require(pinned is None or pinned==ref['sha256'],'CONTROL_SCOPE_PIN')
    return json.loads(b),ref


def read_pin(pin):
    value,actual=read(Path(pin['path']),pin['sha256'])
    require(pin==actual,'CONTROL_PIN')
    return value


def canonical(x):
    return (json.dumps(x,ensure_ascii=False,sort_keys=True,separators=(',',':'),allow_nan=False)+'\n').encode()


def compile_scope():
    a,month=read(LEGACY/'HISTORY2_FIRST_READSET.json','d9dbe9e6f9a32f9a7319d4f3eba1a227558b959cf8249c8d7e1f35eddc383d11')
    b,full=read(LEGACY/'HISTORY2_192_PERIODS.json','58aabfb47238bc1fccd3fb68e99471ad5f4c603964cd756cef603ecc806d0b28')
    p,prespecified=read(C/'PRESPECIFIED_READY.json','37142d543148ec91f34f563592ede2a6281b8a0b20442e08805ddaf5ecbaf85c')
    old,oldref=read(OLD,'178e8b6ac520bcba43c7ba167b67dfb5b2bf2162152794e2fe45d93e048f3d30')
    w,wref=read(WITNESS/'READY.json',READY_SHA)
    ids=sorted(a['output_ids'],key=lambda n:int(n.split(':')[1]))
    expected=[[a['period'],s,sid,a['clock']] for s in a['source_ids'] for sid in ids]
    planned_samples=set(map(tuple,p['sample_keys']))
    require(len(planned_samples)==48 and planned_samples<=set(map(tuple,expected))
            and len(expected)==a['planned_keys']==5190 and p['period']==a['period']=='201001'
            and sha256(canonical(expected)).hexdigest()==p['full_key_sha256'],'SAME_FROZEN_FIRST_SCOPE')
    require(b['output_key_count']==979354 and len(b['periods'])==192
            and len(b['history_nodes'])==264 and len(b['node_reuse_keys'])==69,'SAME_FULL_SCOPE')
    require(len(p['refs'])==711 and p['shared_bytes']==sum(x['bytes'] for x in p['refs'])==29746379
            and len({x['path'] for x in p['refs']})==711,'EXACT_FIRST_OWNED_READSET')
    manifest=read_pin(p['pins']['manifest'])
    # The previously copied tapes will be reused from their shared copies.
    # Plan the reader itself separately from computation to avoid rereads after failures.
    phase=[
       dict(name='OWNED_INPUT_READY', file='INPUT_READY.json', body='A single verified shared copy read passes; Arrow typed checkpoint and exact table/ordinal/clock/quality/read ledger pins.',
            sources=p['refs'], source_objects=711, source_bytes=29746379,
            extra_witness_objects=[w['outputs']['witnesses.jsonl.gz']], extra_witness_bytes=w['outputs']['witnesses.jsonl.gz']['bytes']),
       dict(name='STRICT_INDEPENDENT_EXPECTED_READY',file='EXPECTED_READY.json',rows=48,
            reads='owned input checkpoint only; build C Panel through frozen library and independent adapter before candidate output',
            checks=['exact original sample keys','raw exact Fraction or Decimal','missing and held reasons','per-role witness IDs','own-node clocks and ordinal evidence'],
            excludes=['old candidate numeric outputs','conditional diagnostic values']),
       dict(name='STRICT_PRODUCTION_COMMIT',file='COMPUTE_COMMIT.json',rows=5190,
            reads='owned checkpoint only; load D87 provider components and call normal candidate producer',
            checks=['all expected keys, version, clocks, raw type and audit witnesses','one row per coordinate including NULL and HELD',
                    'lossless D83 shared source locator set compression and separate role-proof ledger']),
       dict(name='INDEPENDENT_COMPARISON_READY',file='COMPARISON_READY.json',rows=5190,sample_numeric_rows=48,
            reads='only owned expected and producer outputs; preserve old-vs-new row status/membership differences as their own artifact',
            checks=['strict comparison by period, native, source and scoring clock','state/reason divergence explicit',
                    'old and new profiles retained separately','old freezes remain pinned']),
    ]
    return dict(status='CANDIDATE_SCOPE_ONLY_REAL_NOT_RUN',candidate_profile=VERSION,first_task=month,
                prerequisite_inputs=dict(output_scope_sha=p['full_key_sha256'],original_sample_pin=prespecified,
                   original_strict_ready=oldref,original_strict_rows=old['strict_rows'],scope_first=month,
                   scope_all=full,witness_ready=wref,owned_manifest=p['pins']['manifest'],
                   owned_retained_rows=manifest['retained_rows'],independent_math=p['selected_math']),
                first_month=dict(keys=5190,original_sample_coordinates=p['sample_keys'],
                                 native_count=2595,reference_nodes=18,cohorts=12,rank_links=5),
                prospective_limits=dict(worker_threads=2,worker_rss_bytes=2<<30,owned_output_bytes=128<<20,
                                        disk_reserve_bytes=8<<30,stage1_shared_bytes=29746379,
                                        source_reopens_allowed=0,capacity_proven=False),
                future_phase_protocol=dict(phases=phase,atomic_commits=True,
                  resume_identity=['candidate_code_version','source snapshot and input manifest pin','witness ready pin and scope',
                                   'period/exact native and role keys','source versions','output schema and checker hash'],
                  restart='Reuse confirmed owned commit only; retain failed stage, never reload original preparation automatically.'),
                full_scope=dict(outstanding_roles='Only first 18 nodes have this candidate witness and scope. Root 69-node nominal reuse leaves 195 outside that 69; both coverage and asof evidence must be separately prepared.',
                                output_months=192,output_keys=979354,native_months=489677,required_reference_nodes=264,
                                production_enabled=False), live_config_changed=False,effects=False)


if __name__=='__main__':
    plan=compile_scope()
    with (HERE/'first_month_candidate_plan.json').open('xb') as out:
        out.write(canonical(plan))
    print(canonical(dict(status=plan['status'],first=plan['first_month']['keys'],
                         samples=len(plan['first_month']['original_sample_coordinates']),
                         full=plan['full_scope']['output_keys'])).decode().strip())
