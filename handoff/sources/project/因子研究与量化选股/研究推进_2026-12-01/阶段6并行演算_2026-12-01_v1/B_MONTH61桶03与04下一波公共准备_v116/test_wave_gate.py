"""Exercise the wave gate without a production payload or a real dispatcher."""
from copy import deepcopy
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

from wave_gate import (HERE, BUILD_FIELDS, collect_artificial, decide, digest,
                       frozen_b108, need, policy_slots, verified)

def main():
    w=frozen_b108()
    f=HERE/'artificial'
    f.mkdir()
    wave=f/'wave'
    native=wave/'artificial_wave'/'native'
    archive=f/'collector'/'artificial_wave'
    runs=f/'run_slots'
    for p in (native,archive,runs):
        p.mkdir(parents=True)
    def write(p,x):
        p=Path(p)
        with p.open('x',encoding='utf-8') as o:
            json.dump(x,o,ensure_ascii=False,sort_keys=True,separators=(',',':'));o.write('\n')
        return w.pin(p)
    pub=write(wave/'wave_plan.json',dict(origin='ARTIFICIAL',planned=['03_2010','04_2010','03_2011']))
    index=write(f/'production_index.json',dict(origin='ARTIFICIAL',wave=pub,never_allow_real_paths=True))
    builds={k:(str(i+1)*64 if k.endswith('sha256') else f'ARTIFICIAL_{k}') for i,k in enumerate(BUILD_FIELDS)}
    expected={str(b):write(f/f'expected_{b:02}.json',dict(origin='ARTIFICIAL',bucket=b)) for b in (3,4)}
    slots=[]
    prepared={}
    for bucket,y in ((3,2010),(4,2010),(3,2011)):
        tag=f'{bucket:02}_{y}'
        work=runs/tag
        n=640000+bucket
        ready=archive/f'job_{tag}'/'RESULT_READY.json'
        full=[(f'{y}01',n,'ARTIFICIAL_ONE','raw'),(f'{y}01',n,'ARTIFICIAL_TWO','raw')]
        whole=digest(full)
        sample=digest(full[:1])
        contract=dict(bucket=bucket,year=y,slot=tag,formal_keys=2,sample_keys=1,
                   full_keys_sha256=whole,sample_keys_sha256=sample,result_ready_path=str(ready),
                   expected_ready=expected[str(bucket)],run_path=str(work),builds=builds)
        plan=dict(exact_scope=dict(native_ids=[n]),phase_keys=dict(H1=dict(keys=2,microbatches=[
                 dict(sequence=1,keys=2,expected_canonical_key_sha256=whole)])))
        pp=write(f/f'plan_{tag}.json',plan)
        release=dict(bucket=bucket,year=y,profile=builds['profile'],stop_before_efficacy=True,
           independent_expectations_sha256=expected[str(bucket)]['sha256'],
           run_path=str(work),batch_plan=pp,prepared_manifest=pub,**{k:v for k,v in builds.items() if k!='profile'})
        rp=write(f/f'release_{tag}.json',release)
        contract['annual_production_release']=rp
        slots.append(contract)
        prepared[tag]=dict(bucket=bucket,year=y,expected=expected[str(bucket)],rows=2,sample_total=1,
             builds=builds,home=f,ranges=[[0,1]],declared_metadata_bytes=8192,
             annual=dict(plan=plan,release=release,release_ref=rp),summary=dict(full_keys=2,sample_keys=1,parts=1,
                      full_sha=whole,sample_sha=sample),approved_parts=['H1_01'],
             job=dict(argv_after_release=['ARTIFICIAL_PRODUCER','--release','<exact_controller_release_path>']),
             refs={k:dict(bytes=5) for k in ('verified_input_v1/sample_prefix.parquet',
                              'expected_v1/expected_rows.jsonl.gz','expected_v1/dependency_nodes.jsonl.gz')})
    p=dict(status='B116_ARTIFICIAL_POLICY_FIXTURE_ONLY',origin='ARTIFICIAL',actual_execution_released=False,
            effects=False,caps=w.CAPS,threads=2,parallel_comparators=1,wave=pub,archive=str(archive),
            production_release_index=index,native=str(native),production_runs=str(runs),builds=builds,
            expected_ready_by_bucket=expected,slots=slots)
    recorded=policy_slots(p,w)
    engines={t:w.engine_for(c)[1] for t,c in prepared.items()}
    def manifest(tag, incomplete=False):
        ctx=prepared[tag]
        v=engines[tag]
        s=recorded[tag]
        out=Path(s['run_path'])
        product=Path(s['result_ready_path']).parent
        product.mkdir()
        commit=out/'baseline/H1_01/commit.json'
        commit.parent.mkdir(parents=True)
        (out/'native_coordinates').mkdir()
        receipts=[]
        for x in sorted(v.expected_output_paths(out,ctx['annual']['plan'])):
            x=Path(x)
            with x.open('xb') as f0:
                f0.write(b'ARTIFICIAL_METADATA_TEST_NO_NUMERIC_DECODER')
            # Object creation records the known bytes. The gate never reads them.
            payload=b'ARTIFICIAL_METADATA_TEST_NO_NUMERIC_DECODER'
            receipts.append(dict(path=str(x),bytes=len(payload),sha256=sha256(payload).hexdigest()))
        cp=write(commit,dict(part='H1_01',phase='H1',keys=2,key_sha256=s['full_keys_sha256'],
                            plain_sha256='a'*64,states={'FINITE':2}))
        receipts.append(cp)
        ep=write(native/f'exit_{tag}.json',dict(year=tag,exit=0,pid=1001,
                   argv=['ARTIFICIAL_PRODUCER','--release',s['annual_production_release']['path']],
                   release=s['annual_production_release']['path'],release_sha256=s['annual_production_release']['sha256']))
        lg=write(native/f'native_{tag}.log',dict(artificial=True))
        annual=dict(year=s['year'],bucket=s['bucket'],job_id=tag,release=s['annual_production_release'],native_exit=0,
                 native_scheduler_receipt=ep,pid=1001,identity='9'*64,run_path=s['run_path'],
                 key_sha256=s['full_keys_sha256'],actual_keys=2,expected_keys=2,exact_planned_keys=True,
                 part_failures=[],uncommitted_attempts=[],plan=ctx['annual']['release']['batch_plan'],
                 prepared_input=pub,output_pins=receipts,output_pinned_bytes=sum(x['bytes'] for x in receipts),
                 commits=[] if incomplete else [dict(part='H1_01',phase='H1',keys=2,key_sha256=s['full_keys_sha256'],
                      plain_sha256='a'*64,states={'FINITE':2},commit=cp)],states={'FINITE':2},phase_keys={'H1':2})
        product_pin=write(product/'production_result.json',dict(status=w.WAITING,independent_numerical_acceptance=False,
               efficacy_started=False,independent_expectations_sha256=ctx['expected']['sha256'],batches=[annual]))
        product_manifest=write(product/'delivery_manifest.json',dict(status=w.WAITING,raw_copies=0,
                         files=[product_pin,ep,lg]))
        return write(product/'RESULT_READY.json',dict(status=w.WAITING,result=product_pin,manifest=product_manifest))
    completed=manifest('03_2010')
    second=manifest('04_2010')
    draft=manifest('03_2011',incomplete=True)
    attempts=[]
    def auditing(event,args):
        if event=='open' and isinstance(args[0],(bytes,str,os.PathLike)):
            pth=Path(os.fsdecode(args[0]))
            if pth.suffix in ('.parquet','.gz','.zip','.npz','.arrow') or pth.name=='commit.json':
                attempts.append(str(pth))
                raise ValueError('NO_NUMERICAL_OR_COMMIT_BODY_IN_PUBLIC_GATE')
    sys.addaudithook(auditing)
    checks=[]
    def check(name,x):
        need(x,'FIXTURE:'+name)
        checks.append(name)
    def reject(name,f,reason):
        try:
            f()
        except (ValueError,KeyError,FileNotFoundError) as e:
            check(name,reason in str(e))
        else:
            check(name,False)
    def get(tag,policy=p,ctx=None):
        return collect_artificial(w,engines.get(tag,engines['03_2010']),policy,tag,ctx or prepared.get(tag,prepared['03_2010']))
    q=get('03_2010')
    q2=get('04_2010')
    check('two_independent_closed_annual_candidates',q['state']==q2['state']=='CANDIDATE_PINNED'
          and q['binding']!=q2['binding'] and len(q['commits'])==1 and len(q['content_bound'])==9)
    check('candidate_is_not_manual_read_authority',q['readset_candidate']['status']
          =='MACHINE_DERIVED_ARTIFICIAL_READSET_NOT_A_CONTROLLER_RELEASE')
    reject('authorised_fixture_cannot_trigger_frozen_real_B108',lambda:w.identity(q['readset_candidate']),
           'CONTROLLER_RELEASE_EXPLICIT_NUMERICAL_ONLY')
    reject('incomplete_year_even_exit0_is_not_queued',lambda:get('03_2011'),'EXACT_ANNUAL_COMMIT_INVENTORY')
    ready=Path(draft['path'])
    missing=ready.rename(ready.with_name('RESULT_READY.pending'))
    check('unpublished_year_waits_for_completion',decide(get('03_2011'),None)=='WAIT')
    missing.rename(ready)
    reject('cross_wave_slot_never_opened',lambda:get('03_2012'),'NOT_IN_THIS_APPROVED_WAVE')
    bad=deepcopy(p)
    bad['slots'][0]['result_ready_path']=p['slots'][1]['result_ready_path']
    reject('cross_year_and_bucket_path_injection',lambda:get('03_2010',bad),'EXACT_OWNER_PATHS')
    bad=deepcopy(p)
    bad['slots'].append(bad['slots'][0])
    reject('duplicate_scope_disallowed',lambda:get('03_2010',bad),'NO_DUPLICATE_WAVE_SLOTS')
    reject('real_origin_not_active_at_all',lambda:get('03_2010',p|{'origin':'REAL'}),'PUBLIC_TEST_MODE_ONLY')
    bad=deepcopy(prepared['03_2010'])
    bad['annual']['release']['launcher_sha256']='f'*64
    reject('mismatched_runtime_pin',lambda:get('03_2010',ctx=bad),'EXACT_PREAPPROVED_YEAR')
    bad=deepcopy(prepared['03_2010'])
    bad['summary']['sample_sha']='e'*64
    reject('mismatched_frozen_sample_digest',lambda:get('03_2010',ctx=bad),'EXACT_PREAPPROVED_YEAR')
    bad=deepcopy(prepared['03_2010'])
    bad['refs']['verified_input_v1/sample_prefix.parquet']['bytes']=32*2**20
    reject('encoded_budget_applies_before_payload_open',lambda:get('03_2010',ctx=bad),'PREDECODER_ENCODED_CAP')
    bad=deepcopy(prepared['03_2010'])
    bad['declared_metadata_bytes']=64*2**20
    reject('combined_control_budget_applies',lambda:get('03_2010',ctx=bad),'COMBINED_CONTROL_CAP')
    bad=deepcopy(p)
    bad['caps']['arrow']*=2
    reject('expanded_caps_disallowed',lambda:get('03_2010',bad),'FIXED_COMPARISON_BUDGET')
    done={'numeric_receipt_complete':True,'identity':q['identity'],'full_keys':2,'sample_keys':1,
          'differences':{'structure':0,'sample':0}}
    completed_entry=verified(q,0,done)
    check('serialized_queue_calls_each_exact_candidate_once',
          [decide(q,None),decide(q2,None),decide(q,completed_entry)]
          ==['START_ONCE','START_ONCE','ALREADY_VERIFIED'])
    check('failed_or_inflight_receipt_blocks_automatic_replay',
          decide(q,{'binding':q['binding'],'status':'FAILED'})=='PRESERVE_ATTEMPT_NO_AUTOMATIC_REPLAY')
    reject('changed_result_pins_cannot_reuse_an_old_acceptance',lambda:decide(q,completed_entry|{'binding':q2['binding']}),
           'SAME_SLOT_HAS_CHANGED_PINS')
    reject('exit0_without_independent_numeric_receipt_not_accepted',lambda:verified(q,0,done|{'numeric_receipt_complete':False}),
           'INDEPENDENT_NUMERIC_COMPARISON_REQUIRED')
    reject('failed_comparison_not_accepted',lambda:verified(q,1,done),'INDEPENDENT_NUMERIC_COMPARISON_REQUIRED')
    reject('wrong_annual_key_count_not_accepted',lambda:verified(q,0,done|{'full_keys':1}),'INDEPENDENT_NUMERIC_COMPARISON_REQUIRED')
    reject('nonzero_independent_difference_not_accepted',
          lambda:verified(q,0,done|{'differences':{'structure':1,'sample':0}}),'INDEPENDENT_NUMERIC_COMPARISON_REQUIRED')
    check('no_formula_decoder_commit_or_real_payload_opened',not attempts)
    out=write(HERE/'artificial_gate_result.json',dict(status='PUBLIC_ARTIFICIAL_GATE_PASS',origin='ARTIFICIAL',
            pid=os.getpid(),checks=checks,ready_candidates=2,failed_partial_slot='03_2011',
            ready_receipts=[completed,second],candidate_bindings=[q['binding'],q2['binding']],
            original_source_opens=0,oracle_output_opens=0,result_part_opens=0,commit_body_opens=0,
            actual_real_authority=False,effects=False))
    print(json.dumps(dict(status='PUBLIC_ARTIFICIAL_GATE_PASS',pid=os.getpid(),checks=len(checks),
              production_bodies_opened=0,real_scope_allowed=False,receipt=out),ensure_ascii=False))

if __name__=='__main__':
    sys.dont_write_bytecode=True
    main()

