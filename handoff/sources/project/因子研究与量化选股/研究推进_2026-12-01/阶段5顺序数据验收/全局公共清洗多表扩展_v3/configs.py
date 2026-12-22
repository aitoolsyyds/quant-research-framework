import copy
from common import *
import pyarrow.parquet as pq

def specs():
    adopted=read_json(OLD/'adopted_configs_117.json')['tables'];out={}
    for t in TABLES:
        s=copy.deepcopy(adopted[t]);f=pq.ParquetFile(s['source_path']);st=Path(s['source_path']).stat()
        assert (st.st_size,st.st_mtime_ns)==(s['source_bytes'],s['source_mtime_ns'])
        assert f.schema_arrow.names==[x['name'] for x in s['fields']]
        s.update(version=VERSION,row_group_counts=[f.metadata.row_group(i).num_rows for i in range(f.metadata.num_row_groups)],authorized_groups=[0],authorized_scope='controller currenttask permitsRG0 only;no other sourceRG',production_build_authorized=True,configuration_implementation='EXACT_EXISTING_CONVERT_PLUS_CONTEXT_ADAPTER;NOT_HISTORICAL_USE_SIGNOFF')
        for field in s['fields']:
            if t=='events' and field['name']=='eventcodes':field['domain_checks']=[];field['event_single_codes']=field['allowed_codes'];field['allowed_codes']=None;field['multicode_validation']='single documented code checked;list grammar unverified;original whole text preserved'
            if t.startswith('holdings') and 'nonnegative' in ' '.join(field.get('domain_constraints',[])).lower() and field['kind']=='decimal' and not any(r['check']=='nonnegative' for r in field['domain_checks']):field['domain_checks'].append({'check':'nonnegative'})
        out[t]=s
    return out

def lookups():
    from storage import read_facts
    data=read_facts(G1/'production','tickers',fields=['table','ticker','native_security_id'])
    result={}
    for context in ['stocks','funds']:
        mapping={};bad=set()
        for row in data.to_pylist():
            if row['table']!=context or row['native_security_id'] is None:continue
            k=row['ticker'];v=row['native_security_id']
            if k in mapping and mapping[k]!=v:bad.add(k)
            else:mapping[k]=v
        result[context]={k:v for k,v in mapping.items() if k not in bad}
    return result
