"""Annotate source rows without changing raw values/units or clearing return windows."""
from pathlib import Path
from datetime import datetime, timezone
from hashlib import sha256
import json
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from action_dispositions import classify

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
SOURCE_DIR = ROOT / '研究数据/Sharadar研究适用性审查_2026-12-01/rights_support_v1'

def main():
    source = SOURCE_DIR / 'actions_native_inputs_units_v2.parquet'
    dictionary_path = SOURCE_DIR / 'action_type_unit_contract.csv'
    dictionary_hash = sha256(dictionary_path.read_bytes()).hexdigest()
    assert dictionary_hash == 'e56eb92baeae8af3ff2bc8e7f927bac4af7b10cf688a15e587b180ff65531865'
    # N/A is the vendor's literal unit label for metadata, not a missing cell.
    definitions = pd.read_csv(dictionary_path, dtype=str, keep_default_na=False)
    assert len(definitions) == definitions.action.nunique() == 64
    dictionary = definitions.set_index('action').to_dict('index')
    cols = ['permaticker','date','action','source_unit_mode','allowed_route','official_unittype']
    data = pq.read_table(source, columns=cols).to_pandas()
    assert len(data) == 723993 and data.action.nunique() == 64
    signatures = data[['action','source_unit_mode','allowed_route','official_unittype']].fillna('').drop_duplicates()
    signatures[['record_purpose','not_additive_cash_or_security','row_value_policy','remaining_event_requirement']] = [
        classify(*row, dictionary) for row in signatures.itertuples(index=False,name=None)]
    assert not signatures.record_purpose.eq('UNRECOGNIZED_OR_CONTRACT_MISMATCH').any()
    signatures['not_additive_cash_or_security'] = signatures.not_additive_cash_or_security.astype(bool)
    base = data.fillna({'source_unit_mode':'','allowed_route':'','official_unittype':''})
    output = base.merge(signatures, on=['action','source_unit_mode','allowed_route','official_unittype'], how='left',validate='many_to_one',sort=False)
    assert len(output) == len(data)
    for col in cols:
        pd.testing.assert_series_equal(output[col], base[col],check_names=False)
    output.insert(0,'source_record_ordinal', np.arange(len(output),dtype='int64'))
    native = pd.to_numeric(output.permaticker, errors='raise')
    integral = native.notna() & np.isfinite(native) & native.gt(0) & native.eq(np.floor(native))
    assert (native.isna() | integral).all()
    output['native_key_status'] = np.where(integral,'NATIVE_CLASS_ID_PRESENT','MISSING_NATIVE_ID_DO_NOT_JOIN')
    output['holding_window_cleared'] = False
    target = HERE / 'action_use_dispositions.parquet'
    output.to_parquet(target,index=False)
    readback = pd.read_parquet(target)
    pd.testing.assert_frame_equal(output,readback)
    checks = {
        'unknown_type_fails_closed': classify('unseen_type','','','',dictionary)[0]=='UNRECOGNIZED_OR_CONTRACT_MISMATCH',
        'merger_marketcap_cannot_be_relabelled_cash': classify('mergerfrom','USD_PER_EVENT_NOMINAL_TARGET_SHARE','METADATA_ONLY_NEVER_SHAREHOLDER_DISTRIBUTION','USD millions',dictionary)[0]=='UNRECOGNIZED_OR_CONTRACT_MISMATCH',
        'split_cannot_be_relabelled_dividend': classify('split','USD_PER_FIXED_SNAPSHOT_SPLIT_ADJUSTED_SHARE','TYPED_CASH_DIVIDEND_NOT_SECOND_SPLIT_ADJUSTMENT','USD/share',dictionary)[0]=='UNRECOGNIZED_OR_CONTRACT_MISMATCH',
        'metadata_not_window_clearance': not readback.holding_window_cleared.any(),
        'terminal_metadata_still_requires_rights': readback.loc[readback.record_purpose.eq('TERMINAL_OR_TARGET_METADATA'),'remaining_event_requirement'].eq('TERMINAL_RIGHTS_AND_FIXED_EXIT_REQUIRED').all(),
        'unit_evidence_requires_basis': readback.loc[readback.record_purpose.eq('SHARE_BASIS_EVIDENCE'),'remaining_event_requirement'].eq('VERIFY_PRICE_AND_SHARE_BASIS').all(),
    }
    assert all(checks.values())
    summary = {'status':'PASS_SOURCE_ROW_ROLE_ANNOTATION_ONLY_NOT_RETURNS',
               'created_at_utc': datetime.now(timezone.utc).isoformat(),
               'source':str(source),'source_bytes':source.stat().st_size,
               'dictionary':str(dictionary_path),'dictionary_sha256':dictionary_hash,
               'source_rows':len(output),'action_types':output.action.nunique(),
               'output':str(target),'output_sha256':sha256(target.read_bytes()).hexdigest(),
               'by_role':output.record_purpose.value_counts().to_dict(),
               'missing_native_rows':int((~integral).sum()),'checks':checks,
               'source_values_and_units_changed':False,'holding_windows_cleared':0,
               'consumer_adoption':'NOT_ADOPTED_BY_OLD_PIPELINES_OLD_TASKS_REMAIN_PAUSED',
               'factor_calculations_run':False,'effect_tests_run':False}
    (HERE/'行动用途分类验收.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2)+'\n')
    print(json.dumps(summary,ensure_ascii=False))

if __name__=='__main__':
    main()
