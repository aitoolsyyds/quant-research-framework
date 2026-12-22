"""Read-only canonical vendor-ME snapshot interface;never consume incomplete source scans."""
import hashlib,importlib.util,json,sys
from pathlib import Path
import pandas as pd,pyarrow.parquet as pq
sys.dont_write_bytecode=True
OUT=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('accepted_size_exact_guard',OUT.parent/'size_adapter_v1_1/adapter.py')
guard=importlib.util.module_from_spec(spec);spec.loader.exec_module(guard)


def read_vendor_size(*,score_month=None,permaticker=None,columns=None,root=OUT):
    root=Path(root);m=json.loads((root/'run_manifest.json').read_text())
    if m.get('status')!='COMPLETE' or m.get('data_complete') is not True or m.get('source_scan_complete') is not True:
        raise ValueError('vendor size panel incomplete;source_scan_complete alone is not consumable')
    if m.get('panel_rows')!=489882:raise ValueError('unexpected canonical row count')
    if hashlib.sha256((root/'policy.json').read_bytes()).hexdigest()!=m['policy_sha256']:
        raise ValueError('policy binding mismatch')
    path=Path(m['output_path']);footer=pq.ParquetFile(path)
    if path.stat().st_size!=m['output_bytes'] or footer.metadata.num_rows!=489882:raise ValueError('panel layout mismatch')
    filters=[]
    if score_month is not None:
        month=guard.exact_native_integer(score_month)
        if month%100 not in range(1,13) or month<100001:raise ValueError('score_month must be YYYYMM')
        filters.append(('score_month','=',month))
    if permaticker is not None:filters.append(('permaticker','=',guard.exact_native_integer(permaticker)))
    required=['score_month','permaticker','security_id','score_at','vendor_reported_marketcap_snapshot_USD','source_row_id','source_available_at','missing_reason']
    selected=None if columns is None else list(dict.fromkeys([*required,*columns]))
    d=pq.read_table(path,columns=selected,filters=filters or None).to_pandas()
    if d.duplicated(['security_id','score_month']).any():raise ValueError('duplicate diagnostic key')
    d.attrs.update(purpose='vendor-reported fixed-snapshot size diagnostics',strict_PIT_vintage_verified=False,
        me_scope='not certified exact classME/companyME',clock='canonical month-end close+1second,not delayed qualification',snapshot_id=m['snapshot_id'],policy_path=str(root/'policy.json'))
    return d
