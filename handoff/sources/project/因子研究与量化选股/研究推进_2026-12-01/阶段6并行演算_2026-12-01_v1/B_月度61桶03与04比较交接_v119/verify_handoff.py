"""Cross-check the exact 32 annual A104/A105 keys against frozen B117 metadata."""
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import sys
from types import ModuleType

HERE=Path(__file__).resolve().parent
NUM=HERE.parent
PROJECT=NUM.parents[2]
CTL=NUM.parents[1]/'中控/新中控接手_2026-12-01'
A104=NUM/'A_MONTH61后续波次通用运行与03_04准备_v104'
A105=NUM/'A_MONTH61桶03与04实际生产绑定_v105'
B117=NUM/'B_月度61桶03与04真实事前预期_v117'
B118=NUM/'B_MONTH61波内年度票据自动独验接入_v118'
B108=NUM/'B_MONTH61后续60桶通用结果比较准备_v108'
MIB=2**20

def require(ok,why):
    if not ok:
        raise ValueError(why)

def pin(path,body):
    return dict(path=str(path),bytes=len(body),sha256=sha256(body).hexdigest())

def main():
    read_bytes=0
    touched=[]
    accepted=set()
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p.suffix in {'.parquet','.arrow','.npz','.zip','.gz'} or p.name in {
                    'production_result.json','commit.json','comparison_ticket.json','dependency_windows.json'}:
                touched.append(str(p))
                raise ValueError('CONTROL_METADATA_ONLY')
    sys.addaudithook(audit)
    def read(path,expected):
        nonlocal read_bytes
        path=Path(path)
        require(path.is_absolute() and path==path.resolve() and path.suffix in {'.json','.py'},'EXACT_CONTROL_FILE')
        size=path.stat().st_size
        require(read_bytes+size<=64*MIB,'READ_CONTROL_BUDGET')
        body=path.read_bytes()
        read_bytes+=len(body)
        ref=pin(path,body)
        require((ref==expected if type(expected) is dict else ref['sha256']==expected)
                and len(body)==size,'CONTROL_PIN_DRIFT:'+path.name)
        accepted.add(path)
        return (json.loads(body) if path.suffix=='.json' else body),ref

    def referenced(ref):
        return read(ref['path'],ref)[0]
    a105_ready, ar=read(A105/'BINDING_READY.json','e2d28661589dfda0e01f4cd48f3aac84b7b4a109ac69996fce28002cab444457')
    require(a105_ready['status']=='PUBLIC_BINDING_CHECKED_NO_EXECUTION_RELEASE'
            and a105_ready['actual_production_started'] is False,'A105_STATIC_CONTROL_ONLY')
    stated=referenced(a105_ready['binding'])
    require(stated['status']=='STATIC_PUBLIC_BINDING_PENDING_REAL_READY_AND_CONTROLLER_RELEASE'
            and stated['production_root_release_pin'] is None and stated['comparison_entry_pin'] is None
            and stated['formula_calls']==stated['production_result_body_opens']==0,'PUBLIC_A105_SCOPE')
    plan=referenced(stated['a104_wave_plan'])
    plan_ref=stated['a104_wave_plan']
    planning=referenced(stated['a104_plan_manifest'])
    a_index=referenced(stated['a104_root_index_template'])
    a117, a117_ref=read(CTL/'B117月度61桶03与04事前独立预期中控限定验收_v1.json',
                        '21df7a57ae1a672cd4bb19003dbf9e0b336dbf298385a66db412f7e496978001')
    delivery, d_ref=read(B117/'delivery_manifest.json','f278e78ae74559defd88da2742273ec775b7c1e273f6baff0b3bfe48b0954c36')
    summary=referenced(delivery['summary'])
    reference_index=referenced(summary['release_index'])
    b118, b118_ref=read(B118/'CODE_READY.json','f01fbd66f87eb992dcc12dd4eb711b35bb6275ed0aac47509d479863ec4ee73c')
    candidate=referenced(b118['proposal'])
    bridge=referenced(b118['handoff'])
    kern=referenced(candidate['B108_kernel'])
    a_code,_=read(Path(stated['a104_wrapper']['path']),stated['a104_wrapper'])
    require(candidate['A104_code']==stated['a104_code'] and candidate['A104_plan']==stated['a104_plan_manifest']
            and candidate['comparison']['comparator']==b118['handoff'] and candidate['B117']==d_ref
            and candidate['actual_comparison_authorized'] is False and b118['actual_comparison_run'] is False
            and a117['status']=='ACCEPTED_PRESPECIFIED_EXPECTATION_PREPARATION_ONLY'
            and a117['production_accepted_keys']==0 and a117['native_exit']==0
            and a117['samples']==summary['samples']==46848
            and a117['full_structure_keys']==summary['full_structure_keys']==886452,'EXACT_RECEIPT_PROVENANCE')
    for field,value in stated['comparison_mode_when_adopted'].items():
        require(candidate['comparison'][field]==value,'A105_B118_COMPARISON_MODE')
    require(candidate['comparison']['automatic_numeric_comparison_authorized'] is True
            and b'if comparator and ready_path.is_file()' in a_code
            and b'EXACT_A104_COMPARISON_TICKET' in bridge, 'PRODUCER_CONSUMER_CONTRACT_VERSION')
    wm=ModuleType('_b119_b108_keys')
    wm.__file__=candidate['B108_kernel']['path']
    exec(compile(kern,wm.__file__,'exec'),vars(wm))
    require(a_index['comparison'] is None and a_index['archive']==stated['archive']
            and a_index['wave_plan']==planning['plan']==plan_ref and a_index['effect_authorized'] is False,
            'SOURCE_INDEX_IS_UNRELEASED')
    expected={(b,y) for b in (3,4) for y in range(2010,2026)}
    def pairs(items):
        out={(r['bucket'],r['year']):r for r in items}
        require(len(out)==len(items)==32 and set(out)==expected,'EXACT_32_SLOT_SET')
        return out
    pj,aj,ij=pairs(plan['ordered_jobs']),pairs(stated['jobs']),pairs(a_index['releases'])
    frozen_plans={x['path']:x for x in planning['files']}
    accepted_by_bucket={}
    release_by={n:ref for n,ref in zip((3,4),reference_index['releases'],strict=True)}
    inputs={}; oracle_bounds={}; selected={}; rows=[]
    body_names=('verified_input_v1/sample_prefix.parquet','expected_v1/expected_rows.jsonl.gz',
                'expected_v1/dependency_nodes.jsonl.gz')
    for bdata in summary['buckets']:
        b=bdata['bucket']; bp=bdata['expected_ready']
        ready=referenced(bp)
        owner=Path(bp['path']).parent
        own_files={str(Path(ref['path']).relative_to(owner)):ref for ref in ready['files']}
        scope=referenced(ready['scope'])
        selected[b]=(scope,ready)
        input_ref=own_files['verified_input_v1/input_receipt.json']
        checked=referenced(input_ref)
        rb=referenced(ready['readback'])
        proposal=stated['buckets'][str(b)]
        require(proposal['expected_paths']['expected_ready']==bp['path'],'EXACT_A105_EXPECTED_READY_PATH')
        require(ready['bucket']==scope['bucket']==b and checked['scope']==ready['scope'] and checked['release_sha256']==ready['release_sha256'] and ready['release_sha256']==release_by[b]['sha256']
                and proposal['independent_oracle_release']==release_by[b]
                and ready['status']=='EXPECTED_READY' and not ready['pending_overlay_years']
                and set(ready['years'])=={str(y) for y in range(2010,2026)}
                and ready['effects'] is False and ready['production_result_opens']==0
                and ready['readback']==bdata['receipts']['readback']
                and checked['status']=='PASS_INPUT_ONLY' and rb['status']=='PASS_ALL_REGISTERED_EXPECTATIONS_AND_DEPENDENCIES'
                and rb['keys']==ready['independent_samples']==23424 and proposal['prespecified_scope']==ready['scope']
                and proposal['prepared_manifest']==scope['base_input_manifest'],'B117_EXPECTATION_AND_INPUT_PAIR')
        require(sum(p['bytes'] for p in checked['public_reference_checkpoints'].values())==301548,
                'EXACT_PUBLIC_CHECKPOINT_BYTES')
        pinned_independent=sum(own_files[name]['bytes'] for name in body_names)+301548
        require(pinned_independent<wm.CAPS['encoded'],'APPROVED_ENCODED_BASELINE')
        oracle_bounds[str(b)]=dict(frozen_independent_and_public_bytes=pinned_independent,
             remaining_single_year_production_encoded_bytes=wm.CAPS['encoded']-pinned_independent,
             actual_production_encoded_bytes=None)
        accepted_by_bucket[str(b)]=bp
        inputs[str(b)]=input_ref
    native=Path(stated['native_root'])
    archive=Path(stated['annual_archive_root'])
    require(native==Path(plan_ref['path']).parent/stated['archive']/'native'
            and archive==A104/'runs'/stated['archive'],'EXACT_A105_B118_ARCHIVES')
    for b,y in sorted(expected,key=lambda s:(s[1],s[0])):
        p,j,t=pj[b,y],aj[b,y],ij[b,y]
        label=f'{b:02}_{y}'
        scope,ready=selected[b]
        annual=ready['years'][str(y)]
        pick=scope['years'][str(y)]
        pref=p['release_template']['batch_plan']
        plan_data=referenced(pref)
        k,_=wm.planned_identity(plan_data,pick,annual,p,b,y,scope['sources'])
        home=archive/f'job_{label}'
        require(j['job_id']==p['job_id']==label and j['plan']==pref==frozen_plans[pref['path']]
                and j['formal_keys']==t['keys']==k['full_keys']
                and j['full_key_sha256']==k['full_sha']
                and j['sample_keys']==k['sample_keys']==1464 and j['sample_key_sha256']==k['sample_sha']
                and j['part_count']==k['parts'] and j['run_path']==p['release_template']['run_path']
                and j['phase_keys']==p['phase_keys'] and j['proposed_controller_annual_release']==t['path']
                and t['bytes'] is t['sha256'] is j['annual_release_resolved_pin'] is None
                and j['comparison_ticket']==str(home/'comparison_ticket.json')
                and j['result_ready']==str(home/'RESULT_READY.json')
                and j['manifest']==str(home/'delivery_manifest.json')
                and j['production_result']==str(home/'production_result.json')
                and j['native_exit']==str(native/f'exit_{label}.json')
                and j['native_log']==str(native/f'native_{label}.log'),
                'ANNUAL_PATH_KEYS_AND_SAMPLE:'+label)
        rows.append(dict(bucket=b,year=y,**k,planned=j,
                         expected_ready=accepted_by_bucket[str(b)],effect_scope=False))
    require(not touched and sum(x['full_keys'] for x in rows)==886452
            and sum(x['sample_keys'] for x in rows)==46848
            and sum(x['parts'] for x in rows)==508,'COMPLETE_32_NO_REAL_ACCESS')
    outcome=dict(status='B119_A104_A105_B117_32_ANNUAL_AXES_MATCH',pid=os.getpid(),
        annual=rows,totals=dict(bucket_years=32,full_keys=886452,sample_keys=46848,parts=508),
        a105_ready=ar,b117_controller_acceptance=a117_ref,b117_delivery=d_ref,b118_ready=b118_ref,
        evidence=dict(control_read_bytes=read_bytes,distinct_control_inputs=len(accepted),
                      native_peak_rss_bytes=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
                      real_payload_opens=0,comparison_calls=0,effects=False))
    out=save('axis_receipt_32_years.json',outcome)
    proposal=dict(status='B119_NON_RUNNABLE_COMPARISON_TEMPLATE_PENDING_CONTROLLER_ADOPTION',
        source_A105_binding=a105_ready['binding'],axis_receipt=out,
        configure_if_adopted=candidate['comparison'],production_comparison_authorized=False,
        controller_index_template=a_index|dict(bucket_independent_expected_ready=accepted_by_bucket,
            bucket_independent_input_acceptance=inputs,
            bucket_independent_oracle_release={str(b):ref for b,ref in release_by.items()}),
        annual_ticket_contract=dict(status='A104_COMPARISON_TICKET_UNDER_EXACT_WAVE',
           fields=['status','production_release_index','comparator','max_parallel_comparators','efficacy',
                   'bucket','independent_expected_ready_sha256','years','commits'],
           annual_item_fields=['bucket','year','job_id','result_ready','manifest','production_result'],
           ticket_publication='A104 exit 0 and complete committed output; numeric acceptance follows B108/B76 only',
           archive_root=str(archive),native_root=str(native)),
        budgets=dict(production=stated['limits'],comparison={
            **wm.CAPS,'threads':2,'parallel_comparators':1,'disk_reserve':wm.RESERVE,
            'numerical_tolerance':wm.TOLERANCE,'per_bucket_encoded_headroom':oracle_bounds,
            'eligible_actual_production_encoded_bytes_known':False}),
        combined_if_overlapped=dict(worker_rss_envelope_bytes=5*2**30,
            worker_output_envelope_bytes=192*MIB,shared_disk_reserve_bytes=8*2**30,
            measurement='arithmetic envelope for two producers and one comparator; coordinator and OS memory separate'),
        scope_note='The annual releases, comparison adoption, native tickets and resulting file pins are still pending',
        execution_note='Use only the adopted exact index and its SHA with B118; no raw/source fallback or automatic retry',
        effects=False)
    bound=save('comparison_release_template.json',proposal)
    print(json.dumps(dict(status=outcome['status'],pid=os.getpid(),summary=out,template=bound,
                        controls=read_bytes,totals=outcome['totals'],encoded=oracle_bounds),ensure_ascii=False),flush=True)

def save(name,data):
    path=HERE/name
    raw=(json.dumps(data,ensure_ascii=False,sort_keys=True,indent=2)+'\n').encode()
    with path.open('xb') as f:
        f.write(raw)
    return pin(path,raw)

if __name__=='__main__':
    main()
