"""Read complete C140 wire and compare against B's frozen independent expectations."""
from collections import Counter
from datetime import datetime
import json
import math
import os
from pathlib import Path

from production import (HERE, KEY, STAGE, STC_PROFILE, REAL_PROFILE, REAL_BOUNDARY, SYNTH_BOUNDARY,
                        digest, frozen_base, require, wire)


def row_key(row):
    return tuple(row[k] for k in KEY)


def same_clock(a,b):
    if a is None or b is None:
        return a is b
    return datetime.fromisoformat(a)==datetime.fromisoformat(b)


def compare_sample(row, want, ordered, *, tol):
    require(row_key(row)==tuple(want['key']), 'SAMPLE_KEY')
    required=want['state']
    pending=required=='PENDING_CERTIFICATE_NUMERIC_INDEPENDENT'
    if pending:
        cert=row.get('certificate') or {}
        if row['status']=='FINITE':
            require(cert.get('certificate_status')=='CERTIFIED_RATIONAL_TARGET'
                    and cert.get('enclosure',{}).get('scale_power2')==256
                    and cert.get('export_certificate',{}).get('raw')==row['raw'],
                    'STC_FINITE_CERTIFICATE_SHAPE')
            proof=dict(certificate=cert,source_seed_identity_sha256=row['seed_identity_sha256'],
                       candidate_scope_sha256=row['candidate_scope_sha256'],key=(row['period_id'],row['source_id'],row['component_id']),
                       signal_at=row['signal_available_at'])
            require(row['certificate_binding_sha256']==digest(proof), 'STC_CERTIFICATE_BINDING')
        else:
            require(row['status']=='HELD' and row['raw'] is None and cert.get('certificate_status')
                    and set(row['reason_codes']) & {'HOLD_UNCERTIFIED_RANGE','HOLD_ENCLOSURE_FLOAT_EXPORT_BOUND'},
                    'STC_PENDING_NONFINITE_REQUIRES_SPECIFIC_CERT_FAILURE')
    else:
        require(row['status']==required, 'INDEPENDENT_STATE')
        expected=want['expected']
        require(row['raw'] is None if expected is None else
                type(row['raw']) in (int,float) and math.isclose(row['raw'],expected,abs_tol=tol['abs'],rel_tol=tol['rel']),
                'INDEPENDENT_VALUE')
        # SMA's oracle identifies the missing required window from the physical
        # leaf rule. Other routes have registered seed-specific reason codes.
        if want['reason_code'] and want['reason_code']!='KNOWN_MISSING_REQUIRED_WINDOW':
            require(want['reason_code'] in row['reason_codes'], 'INDEPENDENT_SEED_REASON')
        elif want['reason_code']=='KNOWN_MISSING_REQUIRED_WINDOW':
            require(row['reason_codes'] and any(atom[3]=='SOURCE_NULL' for atom in ordered), 'PROVED_MISSING_SMA_LEAF')
    require(digest(ordered)==want['ordered_dependency_sha256']
            and row['dependency_locators']==[atom[1] for atom in ordered]
            and len(ordered)==want['dependency_count'], 'INDEPENDENT_ORDERED_LEAVES')
    for col in ('signal_available_at','latest_input_available_at','qualification_asof_at'):
        require(same_clock(row[col],want[col]), 'INDEPENDENT_TIME: '+col)
    if row['source_id']!='TALIB::SMA':
        identity=row.get('seed_identity')
        require((identity.get('seed_date') if identity else None)==want['seed_date']
                and row.get('prefix_bars')==want['prefix_bars']
                and row['seed_boundary_is_ipo'] is False
                and row['recursive_profile']==want['profile'], 'INDEPENDENT_NATIVE_SEED_OR_PROFILE')


def check(req,spec,oracle,ref,out):
    base=frozen_base()
    codec=base.module(req['code']['codec'],'_price265_adopted_readback')
    ready_pin=base.pin(out/'READY.json')
    result=base.obj(ready_pin)
    require(result['scope']==req['mode'] and result['target_sha256']==req['target_sha256']
            and result['input_manifest_sha256']==req['input_manifest_sha256']
            and result['expected']==req['component_keys'] and result['effects'] is False
            and result['production_profile']==REAL_PROFILE and result['stc_profile']==STC_PROFILE
            and result['prepared_once']==req['parts'], 'PRODUCER_READY_IDENTITY')
    targets={(int(n),day) for n,ds in spec['targets'].items() for day in ds}
    catalog={r['source_id']:r for r in base.obj(req['component_catalog'])['sources']}
    bits={key:1<<i for i,key in enumerate(sorted((r['source_id'],c) for r in catalog.values() for c in r['components']))}
    require(len(bits)==316 and sorted(bits)==[tuple(x) for x in spec['catalog_components']]
            and len(targets)*316==req['component_keys'], 'CANONICAL_COMPONENT_UNIVERSE')
    samples={tuple(row['key']):row for row in oracle['expected_rows']+oracle['stc_boundary_and_certificate_only']}
    ordinals=json.loads(base.consume(oracle['ordered_dependencies'],16<<20))
    leaves={tuple(row['key']):row['ordered_close_role_dependencies'] for row in ordinals}
    require(len(samples)==len(leaves)==len(ordinals)==len(oracle['expected_rows'])+len(oracle['stc_boundary_and_certificate_only'])
            and samples.keys()==leaves.keys() and oracle['tolerance']=={'abs':1e-12,'rel':1e-12},
            'SAME_LOCKED_SAMPLE_GRID')
    found=set()
    mismatches=[]
    total=0
    status=Counter()
    slots={}
    file_paths=[Path(x['path']) for x in result['files']]
    require(len(set(file_paths))==len(file_paths) and all(p.is_relative_to(out) for p in file_paths),
            'ONLY_UNIQUE_OWNED_OUTPUT_PATHS')
    windows={int(p.parent.name):f for p,f in zip(file_paths,result['files'],strict=True) if p.name=='window.parquet'}
    require(set(windows)=={n for n,_ in targets}, 'EXACT_WINDOW_NATIVE_SET')
    last_native=None
    window=None
    no_history={tuple(x) for x in spec['true_no_history_pairs']}
    no_history_seen=Counter()
    for p,file_pin in zip(file_paths,result['files'],strict=True):
        if p.name=='window.parquet':
            continue
        require(p.name=='COMMIT.json' and p.parent.name.startswith('block_'), 'EXPECTED_C140_COMMIT_PATH')
        native=int(p.parent.parent.name)
        commit=base.obj(file_pin)
        require(commit['year']==req['year'] and commit['window']==windows[native]
                and commit['input']==req['input_manifest_sha256']
                and all(Path(t['path'])==p.parent/(k+'.parquet') for k,t in commit['tables'].items()),
                'COMMIT_WINDOW_LEDGER_OR_OWNER')
        tables,window=codec.verify_payload(commit,req['codec_cap'],locators=window if native==last_native else None)
        last_native=native
        for row in codec.decode(tables,window):
            key=row_key(row)
            day,security,sid,component=key
            slot=(native,day)
            bit=bits.get((sid,component),0)
            require(slot in targets and bit and not slots.get(slot,0)&bit
                    and security==f'SHARADAR:{native}' and row['native_security_id']==native,
                    'OUTPUT_COMPONENT_GRID_OR_NATIVE')
            slots[slot]=slots.get(slot,0)|bit
            registered=catalog[sid]
            scalar=registered.get('raw_kind',registered.get('scalar_kinds'))
            scalar=scalar[component] if isinstance(scalar,dict) else scalar
            if scalar=='float':
                scalar='float64'
            require(row['scalar_kind']==scalar and all(row[field]==registered[field]
                    for field in ('route_id','source_version','project_version','parameters')),
                    'OUTPUT_TYPE_OR_SOURCE_VERSION')
            app=spec['appointments'][day]
            require(row['origin']==oracle['origin'] and row['actual_available_at'] is row['actual_published_at'] is None
                    and same_clock(row['signal_available_at'],app['score_at'])
                    and same_clock(row['qualification_asof_at'],app['qualification_asof_at'])
                    and (row['latest_input_available_at'] is None or
                         datetime.fromisoformat(row['latest_input_available_at'])<=datetime.fromisoformat(app['score_at'])),
                    'OUTPUT_ORIGIN_OR_MODEL_CLOCK')
            if 'prefix_seed_date' in registered:
                bound=row['candidate_boundary']
                require(bound['coverage_end']==day and bound['native_id']==native and
                        bound['status']==(REAL_BOUNDARY if req['mode']=='prepared_real' else SYNTH_BOUNDARY)
                        and bound['namespace']==1 and bound['qualification_target_sha256']==req['target_sha256']
                        and bound['input_complete_sha256']==req['input_complete']['sha256']
                        and bound['native_index_sha256']==req['native_index']['sha256']
                        and row['candidate_boundary_sha256']==digest(bound)
                        and row['recursive_profile']==(STC_PROFILE if sid=='TALIB::STC' else REAL_PROFILE),
                        'OUTPUT_RECURSIVE_D74_PROFILE_AND_PINS')
            if (day,native) in no_history:
                require(row['raw'] is None, 'NO_OBSERVATION_MUST_NOT_EMIT_NUMERIC')
                no_history_seen[(day,native)]+=1
            if key in samples:
                found.add(key)
                try:
                    compare_sample(row,samples[key],leaves[key],tol=oracle['tolerance'])
                except ValueError as e:
                    mismatches.append({'key':key,'error':str(e)})
            total+=1
            status[row['status']]+=1
        del tables
    require(total==result['expected'] and status==result['observed'] and slots.keys()==targets
            and all(v==(1<<316)-1 for v in slots.values())
            and no_history_seen=={x:316 for x in no_history} and found==samples.keys(),
            'COMPLETE_KEYS_STATES_AND_SAMPLES')
    counts=dict(structure=dict(mode='full',checked=total,expected=result['expected'],differences=0),
                numeric=dict(mode='prespecified_sample',checked=len(oracle['expected_rows']),
                             expected=len(oracle['expected_rows']),
                             differences=sum(x['key'][2]!='TALIB::STC' for x in mismatches)))
    report=dict(schema_version=1,task_id=req['task_id'],task_identity=os.environ.get('PIPELINE_TASK_IDENTITY','0'*64),
        status='passed' if not mismatches else 'rejected',complete=not mismatches,
        scope=dict(year=req['year'],bucket=req['bucket'],family=req['family'],stage=STAGE,efficacy_authorized=False),
        observed=dict(counts=counts,pins=[ready_pin,ref,oracle['ordered_dependencies']],
                      versions=dict(codec=codec.VERSION,recursive=REAL_PROFILE,stc=STC_PROFILE),
                      component_key_sha256=spec.get('component_key_sha256'),
                      stc_boundary_or_certificate_checks=len(oracle['stc_boundary_and_certificate_only']),
                      independent_finite_stc_values=oracle['stc_independent_finite_value_count'],differences=mismatches),
        comparison=dict(mode='prespecified',passed=not mismatches,tolerance=oracle['tolerance']),
        artifacts=[{k:ready_pin[k] for k in ('path','sha256')}],
        limitations=['完整结构与规范行还原。独立数值只覆盖事前样本。STC证书边界检查不是STC数值独算。'])
    receipt=os.environ.get('PIPELINE_RECEIPT')
    if receipt and not mismatches:
        p=Path(receipt)
        attempt=os.environ.get('PIPELINE_ATTEMPT','')
        require(attempt.isdecimal() and int(attempt)>0 and p.is_absolute() and p.resolve()==p
                and p.is_relative_to(HERE.parents[1])
                and p.parts[-4:]==('attempts',req['task_id'],f'check-{int(attempt):03d}','receipt.json')
                and os.environ.get('PIPELINE_TASK_ID')==req['task_id'],'OWNED_SCHEDULER_CHECK_RECEIPT')
        draft=p.with_suffix('.pending')
        with draft.open('xb') as f:
            f.write(wire(report)+b'\n')
            f.flush()
            os.fsync(f.fileno())
        os.link(draft,p)
        draft.unlink()
    print(json.dumps(report,ensure_ascii=False,sort_keys=True),flush=True)
    require(not mismatches,'PRESPECIFIED_SAMPLE_DIFFERENCE')
    return report
