"""One bounded public dispatcher, domain stocks adapter remains read-only."""
from pathlib import Path
import importlib.util
import pyarrow as pa
from legacy import HERE,atomic_json,read_json,digest
from source import BudgetError
import bounded_store
STAGE=HERE.parent;M=HERE.parents[2]/'中控/新中控接手_2026-12-01'

class PublicReader:
    def __init__(self,root):self.root=Path(root);self._stocks_adapter=None
    def stocks_adapter(self):
        entry=read_json(self.root/'catalog.json')['tables']['stocks']
        if entry['status']!='EXTERNAL_ADAPTER_COMPLETE':raise RuntimeError('stock adapter not registered')
        if digest(entry['adapter_path'])!=entry['adapter_sha256'] or digest(entry['descriptor_path'])!=entry['descriptor_sha256']:raise RuntimeError('signed stocks adapter changed')
        if self._stocks_adapter is None:
            spec=importlib.util.spec_from_file_location('approved_G2_legacy_stocks',entry['adapter_path']);m=importlib.util.module_from_spec(spec);spec.loader.exec_module(m);self._stocks_adapter=m.LegacyStocks(entry['descriptor_path'])
        return self._stocks_adapter
    def iter_facts(self,table,fields,*,max_batch_rows=2048,max_batch_bytes=16*1024**2,max_total_rows=None,max_total_bytes=None,purpose='complete_facts',filters=None,as_of=None,availability_policy='verified_only',model_id=None,start=None,end=None,native_keys=None,product_keys=None,row_group_selection=None):
        if table!='stocks':
            if any(x is not None for x in [model_id,start,end,native_keys,product_keys,row_group_selection]):raise ValueError('domain-specific mapping not supported for this table;explicitphysicalfilters only')
            yield from bounded_store.iter_facts(self.root,table,fields,purpose=purpose,filters=filters,as_of=as_of,availability_policy=availability_policy,max_batch_rows=max_batch_rows,max_batch_bytes=max_batch_bytes,max_total_rows=max_total_rows,max_total_bytes=max_total_bytes);return
        for n in [max_batch_rows,max_batch_bytes,max_total_rows,max_total_bytes]:
            if isinstance(n,bool) or not isinstance(n,int) or n<=0:raise ValueError('explicit positive row/byte budgets required')
        if not isinstance(fields,(list,tuple)) or not fields or len(set(fields))!=len(fields):raise ValueError('explicit unique projectionrequired')
        if filters:raise ValueError('stocks uses explicit start/end/native_keys/product_keys;no guessed generic joins')
        if purpose!='complete_facts':raise ValueError('stocks source alreadycomplete;diagnosticRGselection separately tagged')
        rows=bytes_seen=0;adapter=self.stocks_adapter()
        for batch in adapter.iter_batches(fields=fields,start=start,end=end,native_keys=native_keys,product_keys=product_keys,as_of=as_of,availability_policy=availability_policy,model_id=model_id,batch_size=max_batch_rows,row_group_selection=row_group_selection):
            t=pa.Table.from_batches([batch]);size=t.get_total_buffer_size()
            if size>max_batch_bytes or rows+len(t)>max_total_rows or bytes_seen+size>max_total_bytes:raise BudgetError('stock result exceeds explicit row/byte budget;not silentlytruncated')
            rows+=len(t);bytes_seen+=size;yield t
    def materialize_facts(self,table,fields,*,max_rows,max_bytes,**kwargs):
        parts=list(self.iter_facts(table,fields,max_total_rows=max_rows,max_total_bytes=max_bytes,**kwargs));return pa.concat_tables(parts) if parts else pa.table({f:pa.array([]) for f in fields})
    def locate_raw(self,table,ordinals):
        if table=='stocks':
            adapter=self.stocks_adapter();out=adapter.locate(ordinals);return out.replace_schema_metadata({b'source_path':adapter.spec['source']['source_path'].encode(),b'source_file_id':adapter.spec['source']['source_file_id'].encode(),b'status':b'ORIGINAL_PARQUET_LOCATOR_ONLY_NO_PRICE_SOURCE_READ'})
        raise ValueError('financial rawcache pointlookup in bounded_store.resolve_raw;no guessedothernamespace')

def register_stocks(root):
    folder=STAGE/'G2_既有行情注册适配_v1';receipt=M/'G2_行情领域适配组件中控验收_v1.json';r=read_json(receipt);descriptor=read_json(folder/'source_descriptor.json');c=read_json(Path(root)/'catalog.json')
    c['tables']['stocks'].update(status='EXTERNAL_ADAPTER_COMPLETE',adapter_path=str(folder/'legacy_stocks.py'),adapter_sha256=digest(folder/'legacy_stocks.py'),descriptor_path=str(folder/'source_descriptor.json'),descriptor_sha256=digest(folder/'source_descriptor.json'),controller_receipt=str(receipt),facts_rows=descriptor['facts_rows'],typed_paths=65,price_copy_created=False,scope='original65typed/quarantinepaths;overlayidentityonlynotextrafacts',actual_available_at=None,assumed_model_id=descriptor['availability_model_id'])
    atomic_json(Path(root)/'catalog.json',c);atomic_json(HERE/'G2_registration.json',{'controller_receipt':r,'descriptor_path':str(folder/'source_descriptor.json'),'adapter_sha256':digest(folder/'legacy_stocks.py'),'registered':True,'copied_price_rows':0,'normalized_other_source_rows':0,'source_locator':'originalParquetphysicalordinal,nottypedpartitionRG'})
