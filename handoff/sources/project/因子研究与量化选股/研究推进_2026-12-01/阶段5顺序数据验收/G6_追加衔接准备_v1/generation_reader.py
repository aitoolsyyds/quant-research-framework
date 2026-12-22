from common_next import *
import bounded_store as base
import pyarrow as pa,pyarrow.compute as pc,pyarrow.dataset as ds
from collections import Counter

class GenerationReader:
    def __init__(self,path):
        self.spec=read_json(path)
        if self.spec.get('kind')!='G6_COMPOSED_QUALITY_GENERATION':raise RuntimeError('not quality generation')
        for t,e in self.spec['tables'].items():
            if t not in TABLES:raise ValueError('G6 only')
            checked(e['live_state']);checked(e['live_spec']);checked(e['state_snapshot']);checked(e['spec_snapshot'])
    def entry(self,t):
        if t not in self.spec['tables']:raise ValueError('table not registered in generation')
        e=self.spec['tables'][t];checked(e['live_state']);checked(e['live_spec']);return e
    def iter_facts(self,table,fields,**kwargs):
        e=self.entry(table)
        if any(k=='row_issue_mask' for k,op,v in kwargs.get('filters') or []):raise ValueError('overlay-aware predicate not supported;project within explicit budgets')
        wanted=list(fields);needed=wanted[:]
        if 'row_issue_mask' in wanted and 'parquet_physical_ordinal' not in needed:needed.append('parquet_physical_ordinal')
        overlays=[p['row_masks'] for p in e['parts'] if p['row_masks']]
        for batch in base.iter_facts(e['table_root'],table,needed,**kwargs):
            if overlays and 'row_issue_mask' in wanted:
                paths=[checked(o) for o in overlays];ords=batch['parquet_physical_ordinal'];qt=ds.dataset(paths,format='parquet').scanner(columns=['parquet_physical_ordinal','row_issue_mask'],filter=ds.field('parquet_physical_ordinal').isin(ords.combine_chunks()),batch_size=kwargs.get('max_batch_rows',2048),use_threads=False,batch_readahead=1,fragment_readahead=1).to_table()
                if len(qt)>len(batch) or pc.count_distinct(qt['parquet_physical_ordinal']).as_py()!=len(qt):raise RuntimeError('prefixoverlay duplicates')
                ix=pc.index_in(ords,value_set=qt['parquet_physical_ordinal'])
                expected=pa.array([False]*len(batch))
                for part in e['parts']:
                    if part['row_masks']:
                        receipt=part['base_receipt'];expected=pc.or_(expected,pc.and_(pc.greater_equal(ords,receipt['ordinal_min']),pc.less_equal(ords,receipt['ordinal_max'])))
                if not pc.is_valid(ix).equals(expected):raise RuntimeError('legacy overlay prefix coverage incomplete or outofscope')
                replaced=pc.take(qt['row_issue_mask'],ix);old=batch['row_issue_mask']
                selected=pc.if_else(pc.is_valid(ix),replaced,old);combined=pc.bit_wise_or(pc.bit_wise_and(old,pa.scalar(0xFFFFFFFF^8192,pa.uint32())),pc.bit_wise_and(selected,pa.scalar(8192,pa.uint32())))
                batch=batch.set_column(batch.schema.get_field_index('row_issue_mask'),'row_issue_mask',combined)
            md=dict(batch.schema.metadata or {});md.update({b'quality_generation':self.spec['generation_id'].encode(),b'legacy_overlay_prefix':b'ONLY_REGISTERED_PARENT_PARTS',b'canonical_facts_copied':b'0'});yield batch.select(wanted).replace_schema_metadata(md)
    def materialize_facts(self,t,fields,*,max_rows,max_bytes,**kwargs):
        chunks=list(self.iter_facts(t,fields,max_total_rows=max_rows,max_total_bytes=max_bytes,**kwargs));return pa.concat_tables(chunks) if chunks else pa.table({f:pa.array([]) for f in fields})
    def iter_sidecar(self,t,kind,columns,*,max_total_rows,max_total_bytes,max_batch_rows=2048,max_batch_bytes=16*1024**2):
        if kind not in ['quality','errors']:raise ValueError('quality/errors only')
        if any(type(x)is not int or x<=0 for x in [max_total_rows,max_total_bytes,max_batch_rows,max_batch_bytes]):raise ValueError('explicit bounded limits required')
        e=self.entry(t);rows=size_seen=0
        for p in e['parts']:
            path=checked(p[kind]);scan=ds.dataset(path).scanner(columns=columns,batch_size=max_batch_rows,use_threads=False,batch_readahead=1,fragment_readahead=1)
            for rb in scan.to_batches():
                b=pa.Table.from_batches([rb]);n=b.get_total_buffer_size();rows+=len(b);size_seen+=n
                if rows>max_total_rows or size_seen>max_total_bytes or n>max_batch_bytes:raise RuntimeError('sidecar budget exceeded')
                yield b
    def qc(self,t):
        out={}
        for p in self.entry(t)['parts']:
            for f,c in read_json(checked(p['qc'])).items():out.setdefault(f,Counter()).update(c)
        return {f:dict(c) for f,c in out.items()}
