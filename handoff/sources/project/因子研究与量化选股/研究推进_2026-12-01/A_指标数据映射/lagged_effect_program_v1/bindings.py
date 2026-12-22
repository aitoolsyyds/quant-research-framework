"""Metadata preparation and execution gates. No outcome CSV parsing during prepare."""
from pathlib import Path
import hashlib
import json
import pandas as pd
import pyarrow.parquet as pq

HERE=Path(__file__).resolve().parent
A=HERE.parent;WORK=A.parent;ROOT=WORK.parent
CTRL=ROOT/'中控/新中控接手_2026-12-01'
DRAFT=CTRL/'第二批滞后因子事前合同草案_v1.json'
FULL=A/'next_batch_full_features_v1'
C=WORK/'C_程序规则/implementation_v2'
BACKEND=WORK/'D_首批指标计算/statistical_report_v2/statistics_backend.py'
BACKEND_PYTHON=ROOT/'.venv/bin/python'


def sha(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for b in iter(lambda:f.read(8*1024*1024),b''):h.update(b)
    return h.hexdigest()


def ref(path):
    p=Path(path).resolve()
    return {'path':str(p),'bytes':p.stat().st_size,'sha256':sha(p)}


def checked(reference):
    p=Path(reference['path']);assert p.stat().st_size==reference['bytes'] and sha(p)==reference['sha256'],str(p)
    return p


def read(path):return json.loads(Path(path).read_text())
def put(name,value):(HERE/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,default=str,allow_nan=False)+'\n')
def program_code():return {str(p):sha(p) for p in sorted(HERE.glob('*.py'))}


def prepare():
    draft=read(DRAFT);assert draft['status']=='DRAFT_NO_EFFECT_EXECUTION_AUTHORITY'
    first_path=CTRL/'首批正式执行合同_v1.json';first=read(first_path)
    state_path=Path(draft['label_reuse']['source_C_state']['path']);checked(draft['label_reuse']['source_C_state'])
    state=read(state_path);assert state['status']=='COMPLETED_FROZEN_RESEARCH' and state['contract_sha256']==sha(first_path)
    checked(draft['input_features']);checked(draft['numeric_acceptance'])
    checked(draft['label_reuse']['label_acceptance'])
    assert read(draft['label_reuse']['label_acceptance']['path'])['status']=='PASS_EXECUTION_COMPLETENESS_AND_LABEL_INVARIANTS'
    approval_path=checked(draft['label_reuse']['status_input_approval']);approval=read(approval_path)
    assert approval['status']=='PASS_STATISTICAL_REPORT_V2_STATUS_INPUT'
    assert approval['source_C_state_sha256']==sha(state_path)
    mapping_path=checked(approval['status_input_manifest']);status_mapping=read(mapping_path)
    assert status_mapping['status']=='COMPLETE_STATUS_SCHEMA_REPAIR' and status_mapping['source_C_state_sha256']==sha(state_path)
    assert sha(BACKEND)==approval['statistical_code_sha256']['statistics_backend.py']
    features=read(FULL/'consumer_interface.json');config=read(FULL/'config.json')
    canonical=read(config['canonical_entry'])
    assert features['status']=='COMPLETE_READ_ONLY_PURE_FEATURES'
    assert sha(FULL/'config.json')==features['config_sha256']
    assert Path(config['eligibility']).resolve()==Path(first['inputs']['eligibility']['path']).resolve()
    assert sha(config['eligibility'])==first['inputs']['eligibility']['sha256']
    periods=pd.period_range('2010-01','2025-12',freq='M').strftime('%Y%m').tolist()
    assert periods==first['scope']['months'] and set(periods)==set(status_mapping['months'])
    assert len(draft['unique_hypotheses'])==5 and len(draft['primary_tests'])==10
    # Only key/clock/planned dates are read. No realized returns/wealth values.
    plan_ref=first['inputs']['plans'];checked(plan_ref)
    plan_cols=['period_id','horizon_id','signal_available_at','expected_entry_at','expected_exit_at']
    table=pq.read_table(plan_ref['path'],columns=plan_cols)
    schedule=table.group_by(plan_cols).aggregate([('period_id','count')]).to_pandas().rename(columns={'period_id_count':'planned_keys'})
    schedule['period_id']=schedule.period_id.astype(str)
    assert len(schedule)==192*3 and not schedule.duplicated(['period_id','horizon_id']).any()
    assert set(schedule.horizon_id)==set(draft['rules']['horizon_ids'])
    clocks={s['period_id']:pd.Timestamp(s['signal_available_at']) for s in first['schedule']}
    cal=pd.read_csv(config['calendar']);cal['period_id']=pd.to_datetime(cal.session_date).dt.strftime('%Y%m')
    actual=pd.to_datetime(cal.groupby('period_id')['close'].last(),utc=True)+pd.Timedelta(seconds=1)
    assert all(pd.Timestamp(s.signal_available_at)==clocks[s.period_id]==actual.loc[s.period_id] for s in schedule.itertuples())
    schedule.sort_values(['period_id','horizon_id']).to_csv(HERE/'reuse_schedule.csv',index=False)
    source_specs={s['source_id']:s for s in config['specs']}
    for unit in draft['unique_hypotheses']:
        assert all(source_specs[s]['direction']['sign']==unit['direction'] for s in unit['source_ids'])
    snapshot_mapping={'feature_snapshot_id':config['snapshot_id'],'label_contract_snapshot_id':first['snapshot_id'],
                      'literal_ids_equal':config['snapshot_id']==first['snapshot_id'],
                      'interpretation':'two view/run identifiers for controller-approved same fixed Sharadar source snapshot;not silently equated',
                      'authority':'controller continuation explicitly authorized first-pair C label reuse under same pool/snapshot/clocks/plans',
                      'canonical_entry':ref(config['canonical_entry']),'source_directory':canonical['source_directory'],
                      'inherited_stock_download_binding':next(x for x in canonical['source_bindings'] if x['table']=='stocks'),
                      'C_quote_binding':first['inputs']['quotes'],'B_full_daily_store_manifest':ref(WORK/'B_数据适配/full_daily_v1/store/manifest.json'),
                      'future_freeze_must_accept_this_mapping':True}
    put('snapshot_mapping.json',snapshot_mapping)
    metadata={'status':'METADATA_BOUND_OUTCOME_PAYLOAD_NOT_PARSED','draft':ref(DRAFT),'C_state':ref(state_path),
              'C_contract':ref(first_path),'C_kernels':ref(C/'kernels.py'),'D_statistics_backend':ref(BACKEND),
              'D_v2_report_code_reviewed_only':ref(BACKEND.parent/'report.py'),
              'status_approval':ref(approval_path),'status_manifest':ref(mapping_path),
              'label_acceptance':draft['label_reuse']['label_acceptance'],
              'features_interface':ref(FULL/'consumer_interface.json'),'features_config':ref(FULL/'config.json'),
              'canonical_entry':ref(config['canonical_entry']),'eligibility':ref(config['eligibility']),
              'feature_eligible_keys':ref(FULL/'eligible_keys.parquet'),'planned_intervals':plan_ref,
              'reuse_schedule':ref(HERE/'reuse_schedule.csv'),'snapshot_mapping':ref(HERE/'snapshot_mapping.json'),
              'source_feature_files':features['files'],'months':{},
              'outcome_data_parsed_here':False,'new_factor_outcomes_opened':False,
              'remaining_runtime_gates':['formal controller receipt','all per-month feature/label/status key sets','actual clocks/plan intervals','strict labels validation','code/input hash unchanged']}
    source_run=Path(draft['label_reuse']['source_C_run'])
    for period in periods:
        labels=source_run/period/'labels.csv';status_ref=status_mapping['months'][period]
        # Byte digests/header only,never pd.read_csv of the realized label payload.
        label_ref=ref(labels);checked(status_ref)
        with labels.open() as f:label_header=f.readline().rstrip('\r\n')
        with Path(status_ref['path']).open() as f:status_header=f.readline().rstrip('\r\n')
        assert {'period_id','security_id','horizon_id','forward_return','label_status','return_unit','signal_available_at',
                'entry_at','exit_at','expected_entry_at','expected_exit_at','label_as_of'} <= set(label_header.lstrip('\ufeff').split(','))
        assert {'period_id','security_id','horizon_id','missing_reason','entry_zero_volume','exit_zero_volume'} <= set(status_header.lstrip('\ufeff').split(','))
        metadata['months'][period]={'labels':label_ref,'status':status_ref,'label_header':label_header,'status_header':status_header}
    plan=dict(draft)
    plan.update(status='PROGRAM_PLAN_ONLY_WAIT_CONTROLLER_FREEZE',expected_months=periods,
                primary_window='final_historical_review',program_version='lagged-effect-program-v1.0.0',
                source_specifications={s:source_specs[s] for u in draft['unique_hypotheses'] for s in u['source_ids']},
                primary_window_interpretation='202201..202512 final historical review,consistent with first-pair method;explicitly subject to controller freeze',
                baseline_interface='C eligible_baseline and paired_baseline with eligible/scored/labeled denominators per view',
                membership_interface='stateful previous calendar-month top-score members per view+unit,formed before outcomes;missing months explicit',
                source_reuse_mapping='metadata hashes fixed;labels actual key/interval checks deferred until formally authorized execution')
    put('plan.json',plan);put('input_metadata_manifest.json',metadata)
    put('program_manifest.json',{'status':'PLAN_AND_MECHANISM_ONLY_NO_REAL_EFFECT_RUN','code':program_code(),
                                  'plan':ref(HERE/'plan.json'),'inputs':ref(HERE/'input_metadata_manifest.json'),
                                  'snapshot_mapping':ref(HERE/'snapshot_mapping.json'),
                                  'backend_python':str(BACKEND_PYTHON),'formal_receipt_required':True})
    put('freeze_receipt_required_schema.json',{'required_status':'APPROVED_FROZEN_LAGGED_EFFECT_EXECUTION',
        'trial_id':plan['trial_id'],'required_exact_bindings':{'program_manifest_sha256':sha(HERE/'program_manifest.json'),
        'plan_sha256':sha(HERE/'plan.json'),'input_metadata_manifest_sha256':sha(HERE/'input_metadata_manifest.json'),
        'snapshot_mapping_sha256':sha(HERE/'snapshot_mapping.json')},'required_owner_directory':str(CTRL),
        'not_a_receipt':True,'note':'controller must create actual approval after independent review;this schema grants no execution permission'})
    print('PREPARED metadata192 months;real outcome payloads not parsed',flush=True)


def authorize(freeze_path):
    # This is intentionally the first execution action,before any real score or
    # outcome table load. Fixtures call pure engine functions without this path.
    if freeze_path is None:raise ValueError('WAIT_CONTROLLER_FORMAL_FREEZE_NO_REAL_INPUTS_OPENED')
    p=Path(freeze_path).resolve()
    if not p.is_relative_to(CTRL.resolve()) or not p.is_file():raise ValueError('controller-owned actual freeze required')
    receipt=read(p);manifest=read(HERE/'program_manifest.json');plan=read(HERE/'plan.json')
    if receipt.get('status')!='APPROVED_FROZEN_LAGGED_EFFECT_EXECUTION' or receipt.get('trial_id')!=plan['trial_id']:
        raise ValueError('draft is not execution approval')
    expected={'program_manifest_sha256':sha(HERE/'program_manifest.json'),'plan_sha256':sha(HERE/'plan.json'),
              'input_metadata_manifest_sha256':sha(HERE/'input_metadata_manifest.json'),'snapshot_mapping_sha256':sha(HERE/'snapshot_mapping.json')}
    if any(receipt.get(k)!=v for k,v in expected.items()):raise ValueError('freeze binding differs')
    if manifest['code']!=program_code():raise ValueError('program changed since review')
    if 'mechanisms' not in manifest:raise ValueError('mechanism verification not sealed')
    mechanisms=read(checked(manifest['mechanisms']))
    if mechanisms['code']!=manifest['code'] or mechanisms['status']!='PASS_MECHANISMS_ONLY':raise ValueError('mechanism verification differs')
    for key in ['plan','inputs','snapshot_mapping']:checked(manifest[key])
    metadata=read(HERE/'input_metadata_manifest.json')
    for key in ['draft','C_state','C_contract','C_kernels','D_statistics_backend','status_approval','status_manifest','label_acceptance',
                'features_interface','features_config','canonical_entry','eligibility','feature_eligible_keys','reuse_schedule','snapshot_mapping']:
        checked(metadata[key])
    if read(metadata['C_state']['path'])['status']!='COMPLETED_FROZEN_RESEARCH':raise ValueError('C source no longer complete')
    return plan,metadata,ref(p)


def seal():
    manifest=read(HERE/'program_manifest.json');checks=read(HERE/'mechanism_checks.json')
    assert manifest['code']==program_code()==checks['code']
    assert checks['status']=='PASS_MECHANISMS_ONLY' and checks['passed']==checks['total']
    assert checks['real_label_payloads_parsed'] is False and checks['real_effects_executed'] is False
    manifest['mechanisms']=ref(HERE/'mechanism_checks.json')
    manifest['summary_request_shape']=ref(HERE/'summary_request_shape.json')
    manifest['status']='CODE_PLAN_MECHANISMS_READY_WAIT_FORMAL_FREEZE'
    put('program_manifest.json',manifest)
    schema=read(HERE/'freeze_receipt_required_schema.json')
    schema['required_exact_bindings']['program_manifest_sha256']=sha(HERE/'program_manifest.json')
    put('freeze_receipt_required_schema.json',schema)
    print('SEALED mechanism evidence;not an execution approval',flush=True)
