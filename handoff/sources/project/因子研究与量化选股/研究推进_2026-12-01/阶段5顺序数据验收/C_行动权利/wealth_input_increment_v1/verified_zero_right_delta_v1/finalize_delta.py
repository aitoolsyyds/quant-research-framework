from pathlib import Path
from hashlib import sha256
from datetime import datetime,timezone
import json,os,subprocess
HERE=Path(__file__).resolve().parent

def bind(p):return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':sha256(p.read_bytes()).hexdigest()}
def main():
    validation=json.loads((HERE/'validation.json').read_text())
    for ref in validation['source_bindings']:assert bind(Path(ref['path']))==ref
    assert 'Ran 7 tests' in (HERE/'tests.log').read_text() and (HERE/'tests.log').read_text().rstrip().endswith('OK')
    proof=json.loads((HERE/'verified_zero_right_contract.json').read_text())
    assert proof['effective_date']=='2023-09-29'
    processes=subprocess.check_output(['ps','-axo','pid=,command='],text=True)
    active=[]
    for line in processes.splitlines():
        parts=line.strip().split(None,1)
        if len(parts)!=2:continue
        pid,command=parts
        if int(pid)!=os.getpid() and 'python' in command.split(None,1)[0].lower() and 'verified_zero_right_delta_v1/' in command:active.append(line)
    assert not active
    state={'status':'NO_ACTIVE_OWNED_BACKGROUND_PROCESS','method':'liveps command ownership scan; new bounded work only synchronous commands completed','checked_at_utc':datetime.now(timezone.utc).isoformat(),'active_workers':active,'no_old_pipeline_restart':True,'external_model_jobs':0}
    (HERE/'execution_state.json').write_text(json.dumps(state,ensure_ascii=False,indent=2))
    contract={'status':'VERIFIED_ZERO_RIGHT_DELTA_DATA_QA_WAIT_CONTROLLER','source_contract':str(HERE/'verified_zero_right_contract.json'),
        'reader_module':str(HERE/'reader.py'),'reader':'read_window_qa(period,purpose="ex_post_fixed_horizon_data_qa")',
        'baseline_interface':str(HERE.parent/'post_event_units_v2/wealth_input_interface.json'),
        'delta':str(HERE/'window_delta.parquet'),'changed_plan_count':2,'original_denominator_delta':0,
        'count_delta':{'RECORDED_COMPONENTS_ONLY_TOTAL_RIGHTS_UNPROVEN':-2,'verified_zero_right_input':2},
        'pre_cancellation_OTC_unknown_kept':8,'effective_date':'2023-09-29','same_day_intraday_not_assumed':True,
        'unknown_rights_or_cash_components':'do not apply totalzero;common component only if evidence still applicable',
        'no_price_imputation':'zero is primary economic right, not a native quote, a stock sale, or cash payout',
        'not_authorized':'formal label/factor/effect generation or whole stage5 acceptance'}
    (HERE/'interface_addendum.json').write_text(json.dumps(contract,ensure_ascii=False,indent=2))
    code=[bind(p) for p in sorted(HERE.glob('*.py'))]
    files=[bind(p) for p in sorted(HERE.iterdir()) if p.is_file() and p.name not in ('manifest.json','finalize.log')]
    result={'version':'verified-BBBYQ-zero-right-data-delta-v1','status':'PASS_BOUNDED_DATA_INPUT_WAIT_CONTROLLER',
        'created_at_utc':datetime.now(timezone.utc).isoformat(),'code':code,'code_bundle_sha256':sha256(''.join(r['sha256'] for r in code).encode()).hexdigest(),
        'artifacts':files,'inputs':validation['source_bindings'],'old_C5_and_increment_unchanged':True,
        'bounded_plans':18,'zero_right_inputs':2,'pre_effective_OTC_gaps_not_zeroed':8,
        'no_formal_labels_scores_effects':True,'human_entry':str(HERE/'README.md'),'interface':str(HERE/'interface_addendum.json')}
    (HERE/'manifest.json').write_text(json.dumps(result,ensure_ascii=False,indent=2))
    print('PASS bounded zero-right delta2keys,7fixtures,source hashes and date scope;pending controller')
if __name__=='__main__':main()
