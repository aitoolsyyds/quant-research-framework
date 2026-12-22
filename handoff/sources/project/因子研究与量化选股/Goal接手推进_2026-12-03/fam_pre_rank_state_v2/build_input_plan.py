"""Pin per-bucket existing state/input metadata without reading any dataset payload."""
from pathlib import Path
from hashlib import sha256
import datetime
import json

HERE=Path(__file__).resolve().parent


def pin(path,raw=None):
    data=path.read_bytes() if raw is None else raw
    return dict(path=str(path),bytes=len(data),sha256=sha256(data).hexdigest())


def document(ref):
    path=Path(ref['path']);raw=path.read_bytes()
    if path.resolve()!=path or pin(path,raw)!=ref:raise ValueError('METADATA_PIN_DRIFT:'+str(path))
    return json.loads(raw)


def main():
    bindings=json.loads((HERE/'SOURCE_BINDINGS.json').read_bytes())
    for ref in bindings['pins'].values():
        path=Path(ref['path']);raw=path.read_bytes()
        if pin(path,raw)!=ref:raise ValueError('SOURCE_BINDING_DRIFT:'+str(path))
    age=document(bindings['pins']['firmage_result'])
    full=document(bindings['pins']['all64_input_acceptance'])
    if len(age['parts'])!=64 or sum(r['keys']for r in age['parts'])!=489677 or full['buckets']!=64:
        raise ValueError('EXACT_EXISTING_TARGET_AND_INPUT_SCOPE')
    age_by_bucket={r['bucket']:r for r in age['parts']}
    records=[]
    for bucket in full['records']:
        ready=document(bucket['ready']);index=bucket['bucket']
        monthly={key:ready[key]for key in ('prefix','monthly_extension')}
        for ref in [age_by_bucket[index]['pin'],*monthly.values()]:
            path=Path(ref['path'])
            if path.resolve()!=path or path.stat().st_size!=ref['bytes']:raise ValueError('EXISTING_PAYLOAD_STAT_DRIFT')
        records.append(dict(bucket=index,target_keys=age_by_bucket[index]['keys'],firmage_fact_partition=age_by_bucket[index]['pin'],
            monthly_input_ready=bucket['ready'],monthly_inputs=monthly,
            own_join=dict(native='fact.native == monthly.permaticker',month='fact.period YYYYMM -> monthly.month YYYY-MM'),
            source_payload_opens=0))
    if {r['bucket']for r in records}!=set(range(64)):raise ValueError('ALL64_BUCKETS_ONCE')
    mapping=dict(age=dict(value='observed_prefix_count; NEVER FirmAge.value',certainty='prefix_complete and valid fact clock/identity',
                         clock='latest_input_available_at',censor='vendor_left_censored diagnostic only; no FAM exclusion'),
        own_qualification=dict(state='own_qualification.state',known_at='own_qualification.known_at'),
        target_observation=dict(state='target_observation',absence='CONFIRMED_NO_OBSERVATION requires complete prefix and its valid clock',
            presence='existing observed prefix fact or same-native/current-month monthly row at its admitted clock'),
        nominal=dict(value='last_observed_closeunadj',unit='USD_PER_UNADJUSTED_CLASS_SHARE',quality='nominal_price_quality_ready',
            field_mask='endpoint_field_issue_mask & 832 must equal0',clock='assumed_available_at',locator='endpoint_source_row_id',
            endpoint='last observed current-month date; calendar-final-session is NOT an FAM exclusion',
            true_null='Not inferable from A16 NaN/None+false readiness alone; separate pinned explicit-null/non-price-quality witness required'),
        not_consumed=['monthly_price_index_return_last_observed','monthly_return_status','future_months','other reference members','FirmAge.value'])
    result=dict(status='ALL64_EXISTING_INPUT_METADATA_JOIN_PLAN_NOT_EXECUTED',at=datetime.datetime.now(datetime.timezone.utc).isoformat(),
        source_bindings=pin(HERE/'SOURCE_BINDINGS.json'),records=records,field_mapping=mapping,
        real_targets_evaluated=0,payload_bytes_read=0,formula_calls=0,qcut_calls=0,formal_credit=0,
        responsibility='Parent admits exact input artifact buffers, sequences bounded run, verifies output states and any final posting')
    with (HERE/'INPUT_ADAPTATION_PLAN.json').open('x')as stream:json.dump(result,stream,ensure_ascii=False,indent=2)
    code=[pin(HERE/name)for name in ['gate.py','input_adapter.py','build_input_plan.py','test_gate.py']]
    tests=json.loads((HERE/'TEST_RESULT.json').read_bytes())
    candidate=dict(status=f'FAM_OWN_PRE_RANK_GATE_CODE_AND{tests["check_count"]}_ARTIFICIAL_CASES_READY_FOR_PARENT_REVIEW',
        code=code,source_bindings=pin(HERE/'SOURCE_BINDINGS.json'),input_plan=pin(HERE/'INPUT_ADAPTATION_PLAN.json'),tests=pin(HERE/'TEST_RESULT.json'),
        artificial_checks=tests['check_count'],scope='Own no-observation / age<12 / admitted nominal abs(price)<5 exclusions only',
        pass_is_pending_reference_not_final_factor=True,true_null_price_is_not_zero=True,
        real_target_execution=False,full_history_run=False,reference_rank_computed=False,final_factor_complete=False,
        existing_output_or_ledger_modified=False,formal_credit=0,efficacy_authorized=False)
    with (HERE/'READY.json').open('x')as stream:json.dump(candidate,stream,ensure_ascii=False,indent=2)
    print(json.dumps(dict(status=candidate['status'],input_buckets=len(records),checks=tests['check_count'],payload_opens=0)))


if __name__=='__main__':main()
