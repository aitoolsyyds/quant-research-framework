"""Explicit opt-in quality revision; canonical values stay in original parts."""
from common_repair import *
sys.path.insert(0,str(V3))
from unified_reader import PublicReader as ParentReader
import pyarrow as pa,pyarrow.compute as pc,pyarrow.dataset as ds

class CorrectedReader:
    def __init__(self,release_path=None):
        self.release=read_json(release_path or HERE/'release.json')
        if self.release['status']!='COMMITTED_QUALITY_REVISION_PENDING_CONTROLLER':raise RuntimeError('uncommitted quality revision')
        self.parent=ParentReader()
        for t,e in self.release['tables'].items():
            checked(e['parent_state']);checked(e['parent_spec'])
            for part in e['parts']:
                for k in ['quality','errors','row_masks','qc']:checked(part[k])
    def iter_facts(self,table,fields,**kwargs):
        if table not in TABLES:
            yield from self.parent.iter_facts(table,fields,**kwargs);return
        checked(self.release['tables'][table]['parent_state'])
        if any(name=='row_issue_mask' for name,op,v in kwargs.get('filters') or []):raise ValueError('post-overlay rowmask predicates not supported;project/filter explicitly within scanbudget')
        requested=list(fields);needed=requested[:]
        if 'row_issue_mask' in requested and 'parquet_physical_ordinal' not in needed:needed.append('parquet_physical_ordinal')
        for batch in self.parent.iter_facts(table,needed,**kwargs):
            if 'row_issue_mask' in requested:
                ords=batch['parquet_physical_ordinal'];paths=[p['row_masks']['path'] for p in self.release['tables'][table]['parts']]
                overlay=ds.dataset(paths,format='parquet').scanner(columns=['parquet_physical_ordinal','row_issue_mask'],filter=ds.field('parquet_physical_ordinal').isin(ords.combine_chunks()),batch_size=kwargs.get('max_batch_rows',2048),use_threads=False,batch_readahead=1,fragment_readahead=1).to_table()
                if len(overlay)!=len(batch):raise RuntimeError('quality overlay ordinal coverage mismatch')
                ix=pc.index_in(ords,value_set=overlay['parquet_physical_ordinal']);assert ix.null_count==0
                corrected=pc.take(overlay['row_issue_mask'],ix)
                mask=pc.bit_wise_or(pc.bit_wise_and(batch['row_issue_mask'],pa.scalar(0xFFFFFFFF^8192,pa.uint32())),pc.bit_wise_and(corrected,pa.scalar(8192,pa.uint32())))
                batch=batch.set_column(batch.schema.get_field_index('row_issue_mask'),'row_issue_mask',mask)
            meta=dict(batch.schema.metadata or {});meta[b'quality_revision']=VERSION.encode();meta[b'canonical_values']=b'ORIGINAL_PARENT_FACTS_UNCHANGED';yield batch.select(requested).replace_schema_metadata(meta)
    def materialize_facts(self,table,fields,*,max_rows,max_bytes,**kwargs):
        batches=list(self.iter_facts(table,fields,max_total_rows=max_rows,max_total_bytes=max_bytes,**kwargs));return pa.concat_tables(batches) if batches else pa.table({f:pa.array([]) for f in fields})
    def iter_sidecar(self,table,kind,columns,*,max_batch_rows=2048,max_total_rows,max_total_bytes,max_batch_bytes=16*1024**2):
        if table not in TABLES or kind not in ['quality','errors','row_masks']:raise ValueError('unknown quality scope')
        if any(type(x)is not int or x<=0 for x in [max_batch_rows,max_total_rows,max_total_bytes,max_batch_bytes]):raise ValueError('explicit positive limits required')
        checked(self.release['tables'][table]['parent_state']);rows=bytes_seen=0
        for part in self.release['tables'][table]['parts']:
            path=checked(part[kind]);scanner=ds.dataset(path,format='parquet').scanner(columns=columns,batch_size=max_batch_rows,use_threads=False,batch_readahead=1,fragment_readahead=1)
            for rb in scanner.to_batches():
                b=pa.Table.from_batches([rb]);size=b.get_total_buffer_size();rows+=len(b);bytes_seen+=size
                if size>max_batch_bytes or rows>max_total_rows or bytes_seen>max_total_bytes:raise RuntimeError('explicit sidecar budget exceeded')
                yield b.replace_schema_metadata({b'quality_revision':VERSION.encode(),b'parent_facts':b'UNCHANGED'})
    def qc(self,table):
        if table not in TABLES:raise ValueError('not this qualityrevision')
        from collections import Counter
        out={}
        for p in self.release['tables'][table]['parts']:
            for f,c in read_json(checked(p['qc'])).items():out.setdefault(f,Counter()).update(c)
        return {f:dict(c) for f,c in out.items()}
