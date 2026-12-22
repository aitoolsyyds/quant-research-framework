"""One explicit table router, no fact copies or implicit joins."""
from common import *
import bounded_store as frozen
# External API loaded by exact frozen file path.
import importlib.util
loader=importlib.util.spec_from_file_location('signed_v2_public_api',OLD/'public_api.py');legacy=importlib.util.module_from_spec(loader);loader.loader.exec_module(legacy)
import pyarrow as pa

class PublicReader:
    def __init__(self,root=None):self.root=Path(root or HERE/'production');self.external=legacy.PublicReader(OLD/'production')
    def iter_facts(self,table,fields,**kwargs):
        entry=read_json(self.root/'catalog.json')['tables'].get(table)
        if entry is None:raise ValueError('table not registered')
        for bound in entry.get('frozen_metadata',[]):
            if digest(bound['path'])!=bound['sha256']:raise RuntimeError('frozen external metadata drift')
        if entry['route']=='domain' and table in TABLES:
            unsupported={k for k in ['model_id','start','end','native_keys','product_keys','row_group_selection'] if kwargs.get(k) is not None}
            if unsupported:raise ValueError('unregistered domain mappings: '+str(unsupported))
            for k in ['model_id','start','end','native_keys','product_keys','row_group_selection']:kwargs.pop(k,None)
            spec=read_json(self.root/'tables'/table/'spec.json')
            for batch in frozen.iter_facts(self.root/'tables'/table,table,fields,**kwargs):
                md=dict(batch.schema.metadata or {});md.update({b'unit_version':spec['unit_version'].encode(),b'entity_kind':spec['entity_kind'].encode(),b'domain_adapter_version':VERSION.encode()});yield batch.replace_schema_metadata(md)
        elif table in ['descriptions','tickers','metrics','sp500','stocks','fundamentals']:
            yield from self.external.iter_facts(table,fields,**kwargs)
        else:raise ValueError('unknown/unregistered table')
    def materialize_facts(self,table,fields,*,max_rows,max_bytes,**kwargs):
        batches=list(self.iter_facts(table,fields,max_total_rows=max_rows,max_total_bytes=max_bytes,**kwargs));return pa.concat_tables(batches) if batches else pa.table({f:pa.array([]) for f in fields})
    def resolve_raw(self,table,ordinals,fields,*,source_session):
        if table not in TABLES:raise ValueError('external frozen source: use its registered cache/locator;no implicit source reread')
        return frozen.resolve_raw(self.root/'tables'/table,ordinals,fields,source_session=source_session)
