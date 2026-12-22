"""Read public contracts/code only; no numerical payloads or previous results."""
import hashlib,json
from pathlib import Path
ROOT=Path(__file__).resolve().parent
BASE=ROOT.parent
A=BASE/'A_市场66与月窗组件_v8'
def pin(p):
 b=p.read_bytes();return dict(path=str(p),bytes=len(b),sha256=hashlib.sha256(b).hexdigest())
def main():
 s04path=BASE/'A_统一引擎全范围接口审查_v21/shared_extension_batches.json'
 s04=next(x for x in json.loads(s04path.read_text())['batches'] if x['batch']=='S04_MONTHLY_CALENDAR_WINDOWS')
 rows={};inputs=[pin(s04path)]
 for group,sub,code in [('OSAP16','OSAP16_monthly_operator_components_v1','operators.py'),('JKP31','JKP31_monthly_price_index_components_v1','monthly.py')]:
  cp=A/sub/'contract.json';c=json.loads(cp.read_text());kp=pin(A/sub/code);inputs += [pin(cp),kp]
  for entry in c['source_scope']:
   params=entry.get('parameters') or {k:entry[k] for k in ['lags','kind','MR_all_original_missing_guard']}
   rows[entry['source_id']]=dict(source_id=entry['source_id'],source_version=entry['source_version'],group=group,parameters=params,kernel=kp,accepted_input_project_version=c['version'],source_evidence=entry.get('source',entry.get('source_formula')),field_role='MONTHLY_DECIMAL_RETURN' if group=='OSAP16' else 'SNAPSHOT_CLOSEADJ_NATIVE_PRICE_INDEX_RETURN',unit='DECIMAL_RETURN',minimum_count=params.get('minimum_count'),calendar='CONTIGUOUS_CALENDAR_SLOTS_FROM_EXPLICIT_PROJECT_ORIGIN_NOT_VALID_ROW_COUNT',null_rule='EXPLICIT_PROVED_SOURCE_NULL_TO_ZERO_ONLY_OSAP; ABSENCE_IS_NOT_NULL; UNKNOWN_HELD' if group=='OSAP16' else 'NO_FILL; REQUIRE_SOURCE_SPEC_RET_MONTHS; FIRST_PRICE_MONTH_RETURN_LEFT_CENSORED')
 hp=A/'High52_contract.json';inputs += [pin(hp),pin(A/'high52.py')]
 rows['OSAP:2026.10:High52']=dict(source_id='OSAP:2026.10:High52',source_version='9f053398c4995651d822e90d81526d0644c6f3e5',group='HIGH52',parameters={'calendar_month_window':12,'minimum_valid_months':None},kernel=pin(A/'high52.py'),field_role='DAILY_ALREADY_SPLIT_ADJUSTED_P',unit='USD_PER_SHARE',calendar='CURRENT_AND_11_PRIOR_CALENDAR_MONTHS',null_rule='LAST_FINITE_NONNULL_P_CURRENT_MONTH / MAX_ALL_DAILY_P_IN_WINDOW; PROVED_NULL_SKIPPED; PARTIAL_WINDOW_ALLOWED; NO_SECOND_ADJUSTMENT',source_evidence=pin(hp))
 assert set(rows)==set(s04['source_ids']) and len(rows)==48
 for rel in ['B_阶段6统一调用_v15/api.py','B_阶段6统一调用_v15/worker.py','B_统一引擎推广计划_v50/implementation_plan_and_exact533.json','A_市场66与月窗组件_v8/long_seasonal_numeric_v1/contract.json']:
  inputs.append(pin(BASE/rel))
 (ROOT/'specs.json').write_text(json.dumps({'version':'D29_ARTIFICIAL_SHARED_CALENDAR_CONTEXT_v1','count':48,'source_ids':s04['source_ids'],'records':rows},ensure_ascii=False,indent=2)+'\n')
 (ROOT/'input_manifest.json').write_text(json.dumps({'scope':'PUBLIC_CODE_CONTRACT_METADATA_ONLY','files':inputs,'real_payload_reads':0,'old_results_trace_reads':0},ensure_ascii=False,indent=2)+'\n')
if __name__=='__main__':main()
