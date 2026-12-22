"""Transparent classification for preguard code/metadata vs postguard fact bytes."""
from pathlib import Path
def kind(path):
 p=Path(path);name=p.name.lower()
 if p.suffix.lower()in ['.py','.dylib','.so','.yaml','.yml','.c','.h','.cpp']:return'SOURCE_CODE'
 if p.suffix.lower()in ['.parquet','.npz','.csv','.gz','.bin']:return'DATA'
 if name in ['selected_base_lineage.json','monthly_input_lineage.json','rf_values.json','actual_rf_inputs.json','actual_ff3_date_mask.json','khc_assets_original_correction_overlay.json']or('monthly'in name and any(x in name for x in ['input','lineage'])):return'DATA'
 if any(x in name for x in ['raw_results','raw_values','real_history','history_comparisons','artificial','oracle_checks','per_function_diagnosis','interval_scalar_tests']):return'VALIDATION_REFERENCE_ONLY'
 # Source-row pointers, unit contracts, full pool IDs, calendars in JSON and
 # root receipts are explicit schema/identity/scope metadata, not numeric facts.
 return'METADATA'
