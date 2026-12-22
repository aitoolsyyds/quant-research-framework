"""Exercise actual public envelope bindings and negative controls without opening any payload."""
from copy import deepcopy
import json
import os
from pathlib import Path
import sys

import compare as w

INDEX=w.CTL/'A103月度61桶01与02全16年实际演算放行索引_v1.json'
INDEX_SHA='8d8961148e03643afa2a044b5e36ffacb8a873039ac48d2d1557d1e8e34c4789'
ARCHIVE=w.NUM/'A_MONTH61桶01与02实际执行包装准备_v102/runs/a103_b01_b02_2010_2025'
B106=w.NUM/'B_月度61桶01与02真实事前预期_v106/delivery_manifest.json'
B106_SHA='6640349fe9e31a39fff15c97bba96256e734ae6ea291fb5eca5fe3635ea28c8c'

def main():
    body_opens=[]
    def audit(event,args):
        if event=='open' and isinstance(args[0],(str,bytes,os.PathLike)):
            p=Path(os.fsdecode(args[0]))
            if p.suffix in {'.parquet','.gz','.zip','.npz','.arrow'} or p.name=='commit.json':
                body_opens.append(str(p))
                raise ValueError('PUBLIC_PAYOUT_BODY_FORBIDDEN:'+p.name)
    sys.addaudithook(audit)
    idx=w.pin(INDEX)
    w.need(idx['sha256']==INDEX_SHA,'A103_PUBLIC_SCOPE')
    bm=w.pin(B106)
    w.need(bm['sha256']==B106_SHA,'B106_FREEZE_SCOPE')
    known={p['path']:p for p in json.loads(w.read(B106,bm))['linked_evidence']}
    scope=json.loads(w.read(INDEX,idx))
    engine=w.load_engine()
    _,v0=engine.prior_binding().setup()
    _,axis,_=v0.load_b72()
    c=axis.Control()
    result={}
    tests=[]
    def check(name,truth):
        w.need(truth,'PUBLIC_CHECK:'+name)
        tests.append(name)
    def reject(name,fn,reason):
        try:
            fn()
        except ValueError as error:
            check(name,reason in str(error))
        else:
            check(name,False)
    candidates=[]
    for b in (1,2):
        tag=f'{b:02}_2010'
        expected=scope['bucket_independent_expected_ready'][str(b)]
        check(f'B106_PIN_{tag}',known[expected['path']]==expected)
        ctx=w.freeze_inputs(c,idx,b,2010,expected['sha256'])
        b93,v=w.engine_for(ctx)
        builds=w.build_pins(b93,v,c,ctx['annual']['release'])
        check(f'KEPT_B93_B72_LIMITS_{tag}',v.CAPS==w.CAPS and set(builds)=={'commit_verifier_sha256',
               'checkpoint_launcher_sha256','checkpoint_runtime_config_sha256','commit_schema_version'})
        root=ARCHIVE/('job_'+tag)
        ready_path=root/'RESULT_READY.json'
        ready_pin=w.pin(ready_path)
        ready=c.json(ready_path,ready_pin)
        mf=c.json(w.ref_path(ready['manifest']),ready['manifest'])
        doc=c.json(w.ref_path(ready['result']),ready['result'])
        item=dict(year=2010,bucket=b,job_id=tag,result_ready=ready_pin,manifest=ready['manifest'],production_result=ready['result'])
        binding=dict(bucket=b,production_release_index=idx,independent_expected_ready_sha256=expected['sha256'],efficacy=False,years=[item])
        # In-memory schema proof. This draft's status is never a read authority.
        release=binding|{'status':w.READ_STATUS}
        check(f'PRECISE_READSET_SHAPE_{tag}',w.identity(release)==(b,2010,item))
        product,exitref,logref=w.native_refs(ready,mf,doc,item,ctx['wave'],ctx['annual'])
        e=c.json(w.ref_path(exitref),exitref)
        w.check_native(e,product,ctx['job'],ctx['annual']['release_ref'],tag)
        root,parts,commits,bytag=v.check_product(product,ctx['annual'],ctx['summary'],2010)
        check(f'FULL_A102_ENVELOPE_AND_B76_CONTROL_CLOSURE_{tag}',len(bytag)==ctx['summary']['parts']==len(commits)
              and not ({p['path'] for p in parts}&{n['path'] for n in commits}))
        result[str(b)]=dict(year=2010,summary=ctx['summary'],native_pid=e['pid'],part_pins=len(parts),
            commit_pins=len(commits),annual_ready=ready_pin,annual_result=ready['result'],annual_manifest=ready['manifest'],
            native_exit_pin=exitref,native_log_pin=logref)
        candidates.append(binding|{'status':'DRAFT_METADATA_ONLY_NOT_A_READ_AUTHORITY'})
        reject(f'REJECT_MISMATCHED_INDEPENDENT_RECEIPT_{tag}',
               lambda:w.freeze_inputs(axis.Control(),idx,b,2010,'0'*64),'FROZEN_B101_EXPECTED_AND_INPUT_PAIR')
        bad=deepcopy(doc)
        bad['batches'][0]['native_exit']=1
        reject(f'REJECT_INCOMPLETE_ANNUAL_OUTPUT_{tag}',lambda:w.native_refs(ready,mf,bad,item,ctx['wave'],ctx['annual']),
               'EXACT_ONE_SUCCESSFUL_PRODUCTION_YEAR')
        mismatch=e|dict(argv=e['argv'][:-1]+['/wrong'])
        reject(f'REJECT_MISMATCHED_NATIVE_COMMAND_{tag}',lambda:w.check_native(mismatch,product,ctx['job'],
               ctx['annual']['release_ref'],tag),'EXACT_A102_NATIVE_EXIT_AND_ARGV')
        reject(f'DRAFT_IS_NEVER_ADOPTION_{tag}',lambda:w.identity(candidates[-1]),'CONTROLLER_RELEASE_EXPLICIT_NUMERICAL_ONLY')
        reject(f'ONE_YEAR_ONLY_{tag}',lambda:w.identity(release|{'years':[item,item]}),'ONE_ANNUAL_PRODUCT_PER_PROCESS')
        reject(f'MISMATCHED_READY_MANIFEST_{tag}',lambda:w.native_refs(ready|{'manifest':ready['result']},mf,doc,item,
               ctx['wave'],ctx['annual']),'EXACT_A102_READY_AND_MANIFEST')
        wrong=deepcopy(product)
        wrong['commits']=wrong['commits'][:-1]
        reject(f'REJECT_MISSING_COMMIT_{tag}',lambda:v.check_product(wrong,ctx['annual'],ctx['summary'],2010),
               'EXACT_ANNUAL_COMMIT_INVENTORY')
    check('WHOLE_GENERIC_BASE_DOMAIN',len(w.BUCKETS)==60 and len(w.OVERLAY)==4)
    check('NO_BODY_OPEN_OR_REPLAY',not body_opens)
    def save(name,doc):
        p=w.HERE/name
        with p.open('x',encoding='utf8') as out:
            json.dump(doc,out,ensure_ascii=False,indent=2);out.write('\n')
        return w.pin(p)
    save('first_two_root_readset_drafts.json',dict(status='DRAFT_METADATA_ONLY_NOT_A_READ_AUTHORITY',drafts=candidates))
    rep=save('public_result.json',dict(status='PASS_B108_PUBLIC_BINDING_AND_FIXTURES',pid=os.getpid(),checks=tests,
         years=result,bucket_count=60,coverage='A97 base ready years; four pending dual namespace years held outside lane',
         metadata_bytes=c.bytes,source_body_opens=0,production_part_opens=0,old_oracle_body_opens=0,
         assumptions=dict(amount_tolerance=w.TOLERANCE,comparison_caps=w.CAPS),effects=False))
    save('CODE_READY.json',dict(status='PUBLIC_ADAPTER_READY_BEFORE_PRODUCTION_PART_OPENS',
         adapter=w.pin(w.HERE/'compare.py'),public=rep,B106=bm,A103_index=idx,
         exact_readset_shape=w.READ_STATUS,tests=w.pin(w.HERE/'test_public.py'),
         prepared_or_production_part_opens=0))
    print(json.dumps(dict(status='PUBLIC_PASS',pid=os.getpid(),checks=len(tests),full_axis=sum(x['summary']['full_keys'] for x in result.values()),
         independent_samples=sum(x['summary']['sample_keys'] for x in result.values()),prepared_or_result_part_opens=0),ensure_ascii=False),flush=True)

if __name__=='__main__':
    sys.dont_write_bytecode=True
    main()

