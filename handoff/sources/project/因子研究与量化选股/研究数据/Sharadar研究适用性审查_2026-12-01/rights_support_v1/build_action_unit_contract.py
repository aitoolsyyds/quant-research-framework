"""Correct action-type units;leave raw values intact. No wealth implementation."""
from pathlib import Path
import csv,json
from collections import Counter
import pyarrow as pa
import pyarrow.parquet as pq
ROOT=Path(__file__).resolve().parent
V1=ROOT.parent

def main():
    dest=ROOT/'actions_native_inputs_units_v2.parquet'
    if dest.exists():raise FileExistsError('Existing typed output not overwritten')
    definitions={r['indicator']:r for r in json.loads((V1/'derived/official_field_descriptions.json').read_text()) if r['table']=='actiontypes'}
    t=pq.read_table(V1/'derived/actions_native_inputs.parquet');counts=Counter(t['action'].to_pylist());contract=[]
    for action,n in sorted(counts.items()):
        d=definitions.get(action,{})
        mode='RAW_TYPED_ACTION_VALUE_UNIT_OR_BASIS_REVIEW_REQUIRED';route='NOT_AUTOMATIC_WEALTH_COMPONENT'
        if action=='dividend':mode='USD_PER_FIXED_SNAPSHOT_SPLIT_ADJUSTED_SHARE';route='TYPED_CASH_DIVIDEND_NOT_SECOND_SPLIT_ADJUSTMENT'
        elif action=='split':mode='EVENT_POST_SHARES_PER_EVENT_PRE_SHARE';route='UNIT_FACTOR_EVIDENCE_NOT_SECOND_QUANTITY_ADJUSTMENT'
        elif action=='adrratiosplit':mode='ADR_UNDERLYING_SHAREFACTOR_TRANSFORM_NOT_ADDITIVE_STOCK_SPLIT';route='CERTIFICATE_RATIO_METADATA;DO_NOT_MULTIPLY_DUPLICATE_ECONOMIC_SPLIT'
        elif action=='acquisitioncash':mode='USD_PER_EVENT_NOMINAL_TARGET_SHARE';route='CONVERT_TARGET_BASIS;CHECK_OTHER_RIGHTS_CVR_EVENT_DATE'
        elif action=='acquisitionstock':mode='EVENT_NOMINAL_RECEIVER_SHARES_PER_EVENT_NOMINAL_TARGET_SHARE';route='CONVERT_BOTH_CLASS_BASES;CHECK_CVR_ELECTION_FRACTIONS'
        elif d.get('unittype')=='USD millions':mode='USD_MILLIONS_MARKET_CAP_NOT_CASH_CONSIDERATION';route='METADATA_ONLY_NEVER_SHAREHOLDER_DISTRIBUTION'
        elif action in ['spinoff','spinoffdividend']:mode='SPINOFF_EVENT_PER_PARENT_SHARE_BASIS_REVIEW_REQUIRED';route='CHOOSE_SUPPORTED_RIGHT_OR_VALUE_ROUTE_NOT_BOTH'
        contract.append(dict(action=action,rows=n,source_unit_mode=mode,allowed_route=route,official_unittype=d.get('unittype','UNKNOWN'),official_title=d.get('title',''),official_description=d.get('description',''),basis_evidence='Official descriptions plus limited original-rights and split-factor examples;not all-events independent certification'))
    byaction={r['action']:r for r in contract};syms=t['action'].to_pylist()
    t=t.set_column(t.schema.get_field_index('source_unit_mode'),'source_unit_mode',pa.array([byaction[x]['source_unit_mode'] for x in syms]))
    for col in ['official_unittype','allowed_route']:
        t=t.append_column(col,pa.array([byaction[x][col] for x in syms]))
    pq.write_table(t,dest,compression='zstd')
    with (ROOT/'action_type_unit_contract.csv').open('w',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(contract[0]));w.writeheader();w.writerows(contract)
    # Row order,identity and all original values must be unchanged.
    old=pq.read_table(V1/'derived/actions_native_inputs.parquet')
    for col in old.column_names:
        if col!='source_unit_mode':assert t[col].equals(old[col]),col
    assert t.num_rows==723993 and not t['source_unit_mode'].null_count
    summary=dict(rows=t.num_rows,action_types=len(counts),source_values_preserved=True,changed_only_existing_field='source_unit_mode',added_columns=['official_unittype','allowed_route'],wealth_labels_produced=False,unit_basis_examples='rights_units_v1.json',limits='No blanket payout certification;unsupported components/routes remain unresolved;no CVR zero-fill',counts=dict(counts))
    (ROOT/'action_unit_contract_verification.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in summary.items() if k!='counts'},ensure_ascii=False))
if __name__=='__main__':main()
