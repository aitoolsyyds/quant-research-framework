from pathlib import Path
from collections import OrderedDict,Counter
import numpy as np
import pyarrow as pa,pyarrow.parquet as pq
from legacy import digest
class BudgetError(RuntimeError):pass
class RawCacheMiss(RuntimeError):pass
class ByteSource:
    """Byte-charged LRU and once-per-permitted-RG streaming input session."""
    def __init__(self,max_cache_bytes=256*1024**2,max_batch_bytes=16*1024**2,max_rg_encoded_bytes=192*1024**2,batch_rows=2048):
        for value in [max_cache_bytes,max_batch_bytes,max_rg_encoded_bytes,batch_rows]:
            if isinstance(value,bool) or not isinstance(value,int) or value<=0:raise ValueError('positive exact source budgets required')
        self.compacted_batches=0
        self.max_cache_bytes=max_cache_bytes;self.max_batch_bytes=max_batch_bytes;self.max_rg_encoded_bytes=max_rg_encoded_bytes;self.batch_rows=batch_rows;self.cache=OrderedDict();self.bytes=0;self.peak_bytes=0;self.max_seen_batch=0;self.reads=Counter();self.evictions=0;self.uncached_oversized=0;self.bound={}
    def bind(self,spec):
        p=Path(spec['source_path']);st=p.stat();sig=(st.st_size,st.st_mtime_ns)
        if sig!=(spec['source_bytes'],spec['source_mtime_ns']):raise RuntimeError('source stat drift')
        if str(p) not in self.bound:
            f=pq.ParquetFile(p)
            if f.metadata.num_rows!=spec['source_rows'] or f.schema_arrow.names!=[x['name'] for x in spec['fields']]:raise RuntimeError('source footer/schema drift')
            # Source digest is inherited from accepted immutable archive receipt;
            # do not rescan a GB file to hash it at every query/run.
            self.bound[str(p)]=f
        return self.bound[str(p)]
    def remember(self,key,table):
        charge=table.get_total_buffer_size()
        if key in self.cache:old,c=self.cache.pop(key);self.bytes-=c
        if charge>self.max_cache_bytes:self.uncached_oversized+=1;return
        while self.cache and self.bytes+charge>self.max_cache_bytes:
            _,(_,n)=self.cache.popitem(last=False);self.bytes-=n;self.evictions+=1
        self.cache[key]=(table,charge);self.bytes+=charge;self.peak_bytes=max(self.bytes,self.peak_bytes);assert self.bytes<=self.max_cache_bytes
    def iter_group(self,spec,rg,*,allowed_groups,start_offset=0):
        if rg not in allowed_groups:raise PermissionError('RG outside explicit authorized scope')
        f=self.bind(spec)
        if not 0<=rg<f.metadata.num_row_groups:raise ValueError('invalid source RG')
        if f.metadata.row_group(rg).total_byte_size>self.max_rg_encoded_bytes:raise BudgetError('RG encoded/decode working-set estimate exceeds explicit guard')
        if self.reads[(spec['table'],rg)]:raise BudgetError('same RG stream already opened in this session')
        self.reads[(spec['table'],rg)]+=1;offset=0
        for batch in f.iter_batches(batch_size=self.batch_rows,row_groups=[rg],use_threads=False):
            table=pa.Table.from_batches([batch]);n=len(table);charge=table.get_total_buffer_size()
            if charge>self.max_batch_bytes and table.nbytes<=self.max_batch_bytes:
                table=table.take(pa.array(np.arange(n,dtype=np.int64)));charge=table.get_total_buffer_size();self.compacted_batches+=1
            self.max_seen_batch=max(self.max_seen_batch,charge)
            if charge>self.max_batch_bytes:raise BudgetError('decoded batch over input byte limit;never silently grow')
            self.remember((spec['table'],rg,offset),table)
            if offset+n>start_offset:
                skip=max(0,start_offset-offset);yield rg,offset+skip,table.slice(skip)
            offset+=n
    def raw_cached(self,spec,ordinals,fields):
        f=self.bind(spec);prefix=np.cumsum([0]+[f.metadata.row_group(i).num_rows for i in range(f.metadata.num_row_groups)])
        pieces=[]
        for pos,ordinal in enumerate(ordinals):
            if isinstance(ordinal,(bool,np.bool_)) or not isinstance(ordinal,(int,np.integer)) or not 0<=ordinal<spec['source_rows']:raise ValueError('exact physical ordinal required')
            rg=int(np.searchsorted(prefix,ordinal,side='right')-1);offset=int(ordinal-prefix[rg]);found=None
            for key,(table,_) in reversed(self.cache.items()):
                if key[:2]==(spec['table'],rg) and key[2]<=offset<key[2]+len(table):found=(key,table);break
            if found is None:raise RawCacheMiss('raw batch not cached;no implicit source rescan')
            key,table=found;self.cache.move_to_end(key);pieces.append(table.select(fields).slice(offset-key[2],1))
        out=pa.concat_tables(pieces) if pieces else pa.table({n:pa.array([],pa.string()) for n in fields})
        return out.replace_schema_metadata({b'status':b'RAW_FROZEN_PARQUET_CACHE_ONLY',b'csv_logical_ordinal':b'NULL_UNKNOWN',b'source_file_id':spec['source_file_id'].encode()})
    def stats(self):return {'cache_budget_bytes':self.max_cache_bytes,'cache_peak_charged_bytes':self.peak_bytes,'cache_current_charged_bytes':self.bytes,'max_seen_input_buffer_bytes':self.max_seen_batch,'input_batch_byte_limit':self.max_batch_bytes,'RG_decode_estimate_limit':self.max_rg_encoded_bytes,'compacted_batches':self.compacted_batches,'cache_evictions':self.evictions,'uncached_oversized_batches':self.uncached_oversized,'source_RG_streams':{str(k):v for k,v in self.reads.items()},'cache_charge':'Arrow get_total_buffer_size;sharedbuffers may conservatively doublecount;not RSS hardcap'}
