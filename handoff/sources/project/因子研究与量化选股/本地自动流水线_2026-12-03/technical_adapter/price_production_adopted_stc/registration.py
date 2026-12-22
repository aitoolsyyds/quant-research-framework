"""Bind accepted inputs, independent B coordinates, and local scheduler entrypoints."""
import argparse
from hashlib import sha256
import json
import os
from pathlib import Path

from boundary import (ADOPTION, TARGETS, ADOPTION_SHA, HERE, STAGE, STC_PROFILE, REAL_PROFILE, REFERENCE,
                      calculate, digest, frozen, frozen_base, require, wire)

PIPELINE = HERE.parents[1]
PROJECT = PIPELINE.parent
SAMPLE = PIPELINE/'validation/price265_2010_44'
STC_ROOT = SAMPLE/'stc_supplement'
STC_READY_SHA = '581e6ffc984162653804a0e1084154ed40b2352079f62ddf48989bf8814e3359'
STC_MANIFEST_SHA = 'f9f2d31e3281f0a8ec9c23bdacc5c344f44bd26b3b1338df5a8d20422b7e98bc'
STC_CODE_SHA = 'ee21c834027e5faa5364521c0765db72965d244ebd1fad64237fa696d1bd7a76'
PRESPECIFIED_SHA = '27abc443583ac12e8f3f9f8e862356f2a091e8a94592b37da9b03c3f621e4a4b'
TARGET_FILE_SHA = 'eeedc71e04db30e4f785e1d38230d75dbfdc474a1f9eea7e81d83f1dc1312d2e'
EXPECTED_SHA = 'c2bdb46b6d5eab56e907fc81857de345d66442fa2d93a9be16b64e87d8d604dd'
COMPONENT_SHA = 'f2c14191e1351c3ea72f6767286a798a51e50917460344e21ba5a691245be7f0'
TOTAL = 3_208_032
TASK = 'price265-bucket44-year2010'


def control(base, path, expected):
    require(path.is_absolute() and path.resolve()==path and path.is_relative_to(PROJECT)
            and path.stat().st_size<=8<<20,'CONTROL_PATH_OR_CAP')
    raw=path.read_bytes()
    ref=base.pin(path,raw)
    require(ref['sha256']==expected, 'CONTROL_VERSION_MISMATCH: '+path.name)
    return ref, json.loads(raw)


def bind_stc(base, spec_pin, oracle_pin, oracle, *, execute_checker=False):
    manifest_pin, manifest=control(base, STC_ROOT/'delivery_manifest.json', STC_MANIFEST_SHA)
    supplement_pin, supplement=control(base, STC_ROOT/'STC_SUPPLEMENT_READY.json', STC_READY_SHA)
    source,=[r for r in manifest['files'] if Path(r['path'])==STC_ROOT/'stc_reference.py']
    require(manifest['expected']==supplement_pin and source['sha256']==STC_CODE_SHA
            and source['bytes']==(STC_ROOT/'stc_reference.py').stat().st_size
            and supplement['status']=='FROZEN_STC_SAMPLE_EXPECTED_AND_INDEPENDENT_CERTIFICATE'
            and supplement['parent']['EXPECTED_READY.json']==oracle_pin
            and supplement['parent']['PRESPECIFIED_READY.json']==spec_pin
            and supplement['year']==2010 and supplement['bucket']==44
            and supplement['stc_profile']==STC_PROFILE and supplement['effect_tests'] is False
            and supplement['actual_producer_outputs_read']==0
            and supplement['parent_rows_unchanged']==len(oracle['expected_rows'])==42,
            'FROZEN_STC_SUPPLEMENT_IDENTITY')
    old=oracle['stc_boundary_and_certificate_only']
    new=supplement['expected_rows']
    before={tuple(r['key']):r for r in old}
    after={tuple(r['key']):r for r in new}
    require(len(old)==len(new)==len(before)==len(after)==14 and before.keys()==after.keys()
            and all(k[2]=='TALIB::STC' for k in after)
            and sum(r['state']=='FINITE' for r in new)==11 and sum(r['state']=='SOURCE_NULL' for r in new)==3,
            'EXACT_STC_14_PRESPECIFIED_KEYS_AND_STATES')
    fields=('latest_input_available_at','qualification_asof_at','signal_available_at',
            'actual_available_at','actual_published_at','ordered_dependency_sha256','dependency_count',
            'prefix_bars','seed_date','seed_boundary_is_ipo','profile','reason_labels')
    for key,current in after.items():
        parent=before[key]
        require(current['prior_state']==parent['state'] and
                all(current[f]==parent[f] for f in fields) and
                (parent['state']=='PENDING_CERTIFICATE_NUMERIC_INDEPENDENT' or
                 (current['state'],current['reason_code'])==(parent['state'],parent['reason_code'])),
                'STC_SUPPLEMENT_PRESERVES_SEED_CLOCK_AND_ORDER')
    ref=(frozen(STC_ROOT/'stc_reference.py',STC_CODE_SHA,'_price265_independent_stc') if execute_checker else None)
    return new, dict(ready=supplement_pin,manifest=manifest_pin,checker=source), ref


def build():
    base = frozen_base()
    adopted, rule = control(base, ADOPTION, ADOPTION_SHA)
    target_pin, target = control(base, TARGETS, TARGET_FILE_SHA)
    spec_pin, spec = control(base, SAMPLE/'PRESPECIFIED_READY.json', PRESPECIFIED_SHA)
    scope = base.obj(rule['scope_pin'])
    require(rule['stage']==STAGE and rule['efficacy_authorized'] is False
            and rule['new_full_production_enabled'] is False
            and scope['year']=='2010' and scope['bucket']==44 and not scope['effects']
            and target['adoption']==adopted and target['input_scope']==rule['scope_pin'],
            'ADOPTED_CONTROL_IDENTITY')
    require(spec['status']=='PRESPECIFIED_BEFORE_MARKET_PARTS' and spec['component_keys']==TOTAL
            and spec['component_key_sha256']==COMPONENT_SHA and spec['target_sha256']==target['target_sha256']
            and spec['targets']==target['targets'] and digest(target['targets'])==target['target_sha256']
            and spec['profiles']==rule['method_profiles']
            and spec['quote_parts']==scope['parts']
            and scope['qual_npz']==target['qualification_pin']
            and rule['allowed_input_bodies']==[scope['qual_npz'],*scope['parts']],
            'PRE_REGISTERED_SCOPE_TARGETS_AND_MARKET_READSET')
    complete, =[ref for ref in scope['input_controls'] if Path(ref['path']).name=='INPUT_COMPLETE.json']
    for ref in [*scope['parts'],scope['calendar'],scope['native_index'],complete]:
        p=Path(ref['path'])
        require(p.resolve()==p and p.is_relative_to(PROJECT) and
                p.stat().st_size==ref['bytes'],'ADOPTED_MEMBER_METADATA: '+p.name)
    caps=rule['caps']
    b=base.module(base.pin(base.BASE),'_adopted_registration_batch')
    req=dict(stage=STAGE,efficacy_authorized=False,mode='prepared_real',year='2010',bucket=44,
             sources=265,components=316,component_keys=TOTAL,
             task_id=TASK,family='PRICE265',snapshot='B54_REAL_D74_C89_ADOPTED_2010_44',
             code={'batch':base.pin(base.BASE),'codec':base.pin(base.CODEC)},
             component_catalog=base.pin(b.PLAN), calendar=scope['calendar'],native_index=scope['native_index'],
             input_complete=complete, parts=scope['parts'], target_sha256=target['target_sha256'],
             endpoint_block=4,stc_profile=STC_PROFILE,production_profile=REAL_PROFILE,reference_only_profile=REFERENCE,
             prepared_encoded_cap=sum(p['bytes'] for p in scope['parts']),arrow_cap=128<<20,
             codec_cap=32<<20,rss_cap=caps['rss_bytes'],output_cap=caps['output_bytes'],
             disk_reserve=caps['reserve_free_disk_bytes'],threads=caps['threads'],
             input_manifest_sha256=digest([adopted,rule['scope_pin'],target_pin,spec_pin,complete,*scope['parts']]))
    return base, req, spec, dict(adoption=adopted,scope=rule['scope_pin'],targets=target_pin,prespecified=spec_pin)


def bound_job(path, expected, out, *, checking):
    base, req, spec, pins = build()
    require(path.resolve()==path and path.is_relative_to(HERE/'registered')
            and out.resolve()==out and out.is_relative_to(HERE/'outputs'), 'OWNED_TASK_PATHS')
    job = control(base,path,expected)[1]
    require(set(job)=={'request','independent_expected','stc_supplement','output'} and job['request']==req
            and job['output']==str(out),'EXACT_REGISTERED_REQUEST')
    ref=job['independent_expected']
    require(Path(ref['path'])==SAMPLE/'EXPECTED_READY.json' and ref['sha256']==EXPECTED_SHA,'EXACT_B_EXPECTED_OWNER')
    oracle=base.obj(ref)
    require(oracle['status']=='FROZEN_INDEPENDENT_PRICE_EXPECTED' and oracle['before_production'] is True
            and oracle['prespecified']==pins['prespecified'] and oracle['confirmed_c_mask']==pins['targets']
            and oracle['target_sha256']==req['target_sha256'] and oracle['component_key_sha256']==COMPONENT_SHA
            and oracle['component_keys']==TOTAL and oracle['seed_profile']==REAL_PROFILE
            and oracle['stc_profile']==STC_PROFILE and oracle['effects'] is False,
            'B_EXPECTATION_SCOPE_AND_PROFILES')
    rows, pins_stc, checker=bind_stc(base,pins['prespecified'],ref,oracle,execute_checker=checking)
    require(job['stc_supplement']==pins_stc,'EXACT_STC_REGISTRATION_PINS')
    return req,spec,oracle,ref,rows,pins_stc,checker


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('action',choices=['plan','compute','check'])
    parser.add_argument('args',nargs='*')
    cli=parser.parse_args()
    if cli.action=='plan':
        require(len(cli.args)==1,'PLAN_OUTPUT_REQUIRED')
        out=Path(cli.args[0])
        require(out.resolve()==out and out.parent==HERE,'OWNED_PLAN')
        base,request,spec,pins=build()
        oracle_pin,oracle=control(base,SAMPLE/'EXPECTED_READY.json',EXPECTED_SHA)
        require(oracle['target_sha256']==request['target_sha256'] and oracle['prespecified']==pins['prespecified']
                and oracle['confirmed_c_mask']==pins['targets'] and len(oracle['expected_rows'])==42
                and oracle['stc_independent_finite_value_count']==0,'EXACT_B_EXPECTED_REGISTRATION')
        _, pins_stc, _=bind_stc(base,pins['prespecified'],oracle_pin,oracle)
        plan=dict(status='CANDIDATE_FOR_CONTROLLER_REGISTRATION',execution_enabled=False,
                  stage=STAGE,effects=False,pins=pins, request=request,
                  scheduler=dict(producer_argv_tail=['compute','<registered-request>','<request-sha256>','<output-dir>'],
                                 checker_argv_tail=['check','<registered-request>','<request-sha256>','<output-dir>'],
                                 mode='fresh_only', family='PRICE265',output_args=[3],max_attempts=1,
                                 checker_artifact='READY.json'),
                  target=dict(dates=252,eligible_security_dates=10152,eligible_natives=44,component_keys=TOTAL,
                              component_key_sha256=COMPONENT_SHA,true_no_history_coordinates=spec['true_no_history_pairs']),
                  independent_expected=oracle_pin,stc_supplement=pins_stc,
                  limitations=['Full bucket-year footprint and wall time unverified at 64 MiB.',
                               'Producer replays native prefix per endpoint. Incremental state is not registered.',
                               'Existing result-recovery validation applies to completed columnar blocks; this job is fresh-only.'])
        with out.open('xb') as f:
            f.write(wire(plan)+b'\n')
        print(dict(path=str(out),component_keys=TOTAL,commercial_quote_body_reads=0),flush=True)
        return
    require(len(cli.args)==3 and os.environ.get('PIPELINE_TASK_ID')==TASK,'SCHEDULER_REGISTERED_TASK_ONLY')
    job,digest_,out=cli.args
    req,spec,oracle,ref,rows,pins_stc,checker=bound_job(Path(job),digest_,Path(out),checking=cli.action=='check')
    if cli.action=='compute':
        targets={int(n):days for n,days in spec['targets'].items()}
        calculate(req,Path(out),appointments=list(spec['appointments'].values()),targets=targets)
    else:
        from readback import check
        check(req,spec,oracle,ref,Path(out),stc_rows=rows,stc_pin=pins_stc['ready'],
              check_stc=checker.check_result_certificate)


if __name__=='__main__':
    main()
