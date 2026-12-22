from pathlib import Path
from hashlib import sha256
from datetime import datetime,timezone
import csv,json,subprocess,os
HERE=Path(__file__).resolve().parent

def bind(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha256(p.read_bytes()).hexdigest()}
def main():
    contracts=json.loads((HERE/'field_contracts.json').read_text())['fields']
    with (HERE/'source_to_normalized_mapping.csv').open(encoding='utf-8-sig') as f:mapping=list(csv.DictReader(f))
    assert {(r['table'],r['source_field']) for r in mapping}=={(r['table'],r['source_field']) for r in contracts}
    assert len(mapping)==34 and sum(r['physical_present'] for r in contracts)==33
    assert sum(r['field_unit_conflict'] for r in contracts)==1
    assert next(r for r in contracts if r['table']=='insiders' and r['source_field']=='securityadcode')['missing_contract']['implicit_pandas_na_conversion'] is False
    assert all(r['validation_status'].startswith('CONTRACT_ONLY') for r in contracts)
    for ref in json.loads((HERE/'input_bindings.json').read_text())['metadata_and_code']:assert bind(Path(ref['path']))==ref
    processes=subprocess.check_output(['ps','-axo','pid=,command='],text=True);active=[]
    for line in processes.splitlines():
        p=line.strip().split(None,1)
        if len(p)==2 and int(p[0])!=os.getpid() and 'python' in p[1].split(None,1)[0].lower() and 'C_全局行动事件内部人合同/' in p[1]:active.append(line)
    assert not active
    result={'status':'PASS_CONTRACT_METADATA_READBACK_ONLY_WAIT_B_AND_CONTROLLER','json_fields':34,'csv_fields':34,'physical_fields':33,
        'documented_absent_fields':1,'unit_conflict_fields':1,'input_bindings_match':True,'raw_paid_value_scans':0,'financial_values_generated':0,
        'no_legacy_execution':True,'no_active_owned_background_process':True,'not_full_table_materialization_acceptance':True,
        'actual_command':'project .venv-qlib/bin/python -B '+str(HERE/'build_contracts.py'),'checked_at_utc':datetime.now(timezone.utc).isoformat()}
    (HERE/'independent_contract_readback.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
    codes=[bind(p) for p in sorted(HERE.glob('*.py'))]
    artifacts=[bind(p) for p in sorted(HERE.iterdir()) if p.is_file() and p.name not in ('manifest.json','finalize.log')]
    manifest={'version':'C_actions_events_insiders_semantic_contract_v1','status':'DELIVERED_CONTRACT_ONLY_WAIT_CONTROLLER_AND_B_UNIFIED_PROTOCOL',
        'created_at_utc':datetime.now(timezone.utc).isoformat(),'exclusive_root':str(HERE),'human_entry':str(HERE/'README.md'),
        'code':codes,'code_bundle_sha256':sha256(''.join(r['sha256'] for r in codes).encode()).hexdigest(),'artifacts':artifacts,
        'scope':'3tables33physicalfields+1documentedunpopulatedslot;metadata/code/priorstats only',
        'no_B_A_or_formal_state_writes':True,'no_models_or_new_tasks':True,'new_typed_materialized_rows':0,
        'inputs':str(HERE/'input_bindings.json'),'coverage':str(HERE/'validation.json'),'next':'B absorbs semantic constraints into its sole shared protocol; root independently accepts; no self-advance'}
    (HERE/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
    print('PASS33/33physical fields+1explicit absent slot,metadata bindings; no fulltable scan/materialization')
if __name__=='__main__':main()
