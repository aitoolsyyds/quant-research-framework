"""Read exact Parquet header/trailer/footer ranges; never a column-page prefix."""
from pathlib import Path
import struct
import pyarrow as pa,pyarrow.parquet as pq

def inspect(path,columns):
 p=Path(path);before=p.stat();ranges=[]
 with p.open('rb',buffering=0)as f:
  f.seek(0);header=f.read(4);ranges.append([0,4])
  f.seek(before.st_size-8);tail=f.read(8);ranges.append([before.st_size-8,before.st_size]);size=struct.unpack('<I',tail[:4])[0]
  if header!=b'PAR1'or tail[4:]!=b'PAR1'or size<=0 or size+12>before.st_size:raise ValueError('NOT_SUPPORTED_STANDARD_PARQUET_FOOTER')
  start=before.st_size-8-size;f.seek(start);footer=f.read(size);ranges.append([start,start+size]);assert len(footer)==size
 pf=pq.ParquetFile(pa.BufferReader(b'PAR1'+footer+tail));schema=pf.schema_arrow
 if not set(columns)<=set(schema.names):raise ValueError('FOOTER_COLUMNS_MISSING')
 rgs=[];offset=0
 for i in range(pf.num_row_groups):
  rg=pf.metadata.row_group(i);chunks=[]
  for j in range(rg.num_columns):
   c=rg.column(j)
   if c.path_in_schema not in columns:continue
   starts=[x for x in [c.dictionary_page_offset,c.data_page_offset]if x is not None and x>0];lo=min(starts);hi=lo+c.total_compressed_size
   chunks.append({'column':c.path_in_schema,'start':lo,'end':hi,'compressed_bytes':c.total_compressed_size,'uncompressed_bytes':c.total_uncompressed_size})
  rgs.append({'row_group':i,'rows':rg.num_rows,'file_row_start':offset,'chunks':chunks});offset+=rg.num_rows
 after=p.stat();assert(before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns)
 return {'path':str(p.resolve()),'bytes':before.st_size,'mtime_ns':before.st_mtime_ns,'rows':offset,'schema':{n:str(schema.field(n).type)for n in columns},'row_groups':rgs,'source_metadata_read_ranges':ranges,'source_footer_bytes_read':size+12,'column_page_bytes_read':0,'footer_start':start}
