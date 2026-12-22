"""112-field D contract plus frozen G1 references; source metadata only."""
from pathlib import Path
import json,pyarrow.parquet as pq
from legacy import HERE,G1,VERSION
STAGE=HERE.parent;R=HERE.parents[2]
D=STAGE/'D_全局财报持仓合同/field_contracts_176.json'
def fundamental_spec():
    contract=json.loads(D.read_text())['fields'];by={f['field']:f for f in contract if f['table']=='fundamentals'};data=R/'研究数据/Sharadar全历史_2026-12-01/clean';source=data/'fundamentals.parquet';audit=json.loads((data/'fundamentals.audit.json').read_text());p=pq.ParquetFile(source);stat=source.stat();fields=[]
    for name in p.schema_arrow.names:
        d=by[name];kind='date' if d['normalized_type']=='date32_nullable' else 'decimal' if 'decimal' in d['normalized_type'] else 'text'
        fields.append({'name':name,'kind':kind,'decimal_precision':76,'decimal_scale':18,'scale_power10':0,'conversion_confirmed':True,'source_unit':d['source_unit'],'normalized_unit':d['canonical_unit'],'currency_basis':d['currency_basis'],'domain_contract':d,'domain_checks':[{'check':'allowed_codes','values':['ARY','ARQ','ART','MRY','MRQ','MRT'],'basis':'approved dimension contract'}] if name=='dimension' else [],'allowed_codes':['ARY','ARQ','ART','MRY','MRQ','MRT'] if name=='dimension' else None})
    assert len(fields)==112 and sum(f['kind']=='decimal' for f in fields)==105
    return {'table':'fundamentals','version':VERSION,'source_path':str(source.resolve()),'source_file_id':audit['parquet_sha256'],'source_bytes':stat.st_size,'source_mtime_ns':stat.st_mtime_ns,'source_rows':p.metadata.num_rows,'source_row_groups':p.metadata.num_row_groups,'row_group_counts':[p.metadata.row_group(i).num_rows for i in range(p.metadata.num_row_groups)],'fields':fields,'candidate_keys':audit['primary_keys'],'source_snapshot_id':'sharadar-full-history-2026-12-01-fixed-snapshot','source_integrity_mode':'accepted prior digest + current exactsize/mtime/footer/schema;no GB rehash','domain_contract':str(D),'authorized_groups':[0],'authorized_scope':'first originalRG only,not fulltable'}

def native_lookup():
    # Only new committed G1 facts, not original tickers input. No G1 mutation.
    from storage import read_facts
    data=read_facts(G1/'production','tickers',fields=['ticker','native_security_id'],filters=[('table','=','fundamentals')]);mapping={};ambiguous=set()
    for r in data.to_pylist():
        key=r['ticker'];value=r['native_security_id']
        if key in mapping and mapping[key]!=value:ambiguous.add(key)
        else:mapping[key]=value
    return {k:v for k,v in mapping.items() if k not in ambiguous and v is not None}
