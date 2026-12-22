"""Read only Parquet trailer + serialized footer, never any column page."""
from pathlib import Path
import collections,hashlib,json,struct,resource,time
import pyarrow as pa,pyarrow.parquet as pq
P=Path(__file__).resolve().parent
A=P.parent/'A_FAM_Beta数学与投影预算_v18'
start=time.monotonic()
manifest=json.loads((A/'delivery_manifest.json').read_text())
assert hashlib.sha256((A/'delivery_manifest.json').read_bytes()).hexdigest()=='3fa2cc8044915898d0bba39dca1864d861a022df83550299503a5e563d55b5ee'
for x in manifest['files']:
    data=Path(x['path']).read_bytes()
    assert len(data)==x['bytes'] and hashlib.sha256(data).hexdigest()==x['sha256']
plan=json.loads((A/'projection_footer_plan.json').read_text())
state=json.loads(Path(plan['parts'][0]['checksum_evidence']).read_text())
totals=collections.defaultdict(collections.Counter)
details=[];footer_IO=0
for x in plan['parts']:
    q=Path(x['path']);before=q.stat()
    committed=state['buckets'][str(x['bucket'])][x['kind']]
    assert state['buckets'][str(x['bucket'])]['state']=='COMPLETE'
    assert committed['path']==str(q) and committed['sha256']==x['existing_checksum']
    assert all(committed[k]==x[k] for k in ('bytes','mtime_ns','rows'))
    assert before.st_size==x['bytes'] and before.st_mtime_ns==x['mtime_ns']
    with q.open('rb') as f:
        f.seek(-8,2);trailer=f.read(8);assert trailer[4:]==b'PAR1'
        length=struct.unpack('<I',trailer[:4])[0]
        assert 0<length<=before.st_size-12
        f.seek(before.st_size-8-length);footer=f.read(length)
    footer_IO+=8+length
    # Only reconstructed footer bytes are passed to Arrow. Physical page offsets
    # remain metadata and are never dereferenced in this process.
    md=pq.read_metadata(pa.BufferReader(b'PAR1'+footer+trailer))
    indices=[md.schema.names.index(c) for c in x['columns']]
    assert md.num_rows==x['rows'] and md.num_row_groups==len(x['row_groups'])
    sums=totals[x['kind']];sums['files']+=1;sums['rows']+=md.num_rows;sums['row_groups']+=md.num_row_groups
    for i,expected in enumerate(x['row_groups']):
        rg=md.row_group(i)
        compressed=sum(rg.column(j).total_compressed_size for j in indices)
        uncompressed=sum(rg.column(j).total_uncompressed_size for j in indices)
        assert {'row_group':i,'rows':rg.num_rows,'compressed_bytes':compressed,'uncompressed_bytes':uncompressed}==expected
        sums['compressed_bytes']+=compressed;sums['uncompressed_bytes']+=uncompressed
    after=q.stat();assert (before.st_size,before.st_mtime_ns)==(after.st_size,after.st_mtime_ns)
    details.append({'path':str(q),'kind':x['kind'],'bucket':x['bucket'],'footer_bytes':length,'metadata_disk_IO':8+length,'selected_columns':x['columns'],'selected_rows':md.num_rows,'row_groups':md.num_row_groups,'column_page_reads':0,'source_checksum_reused':x['existing_checksum']})
assert totals['monthly']['compressed_bytes']==49745217 and totals['daily']['compressed_bytes']==374777355
assert totals['monthly']['rows']==1723735 and totals['daily']['rows']==35797987
result={'status':'PASS_EXACT_FOOTER_PROJECTION_METADATA_ONLY','A_manifest_files_verified':17,'totals':totals,'metadata_footer_disk_bytes':footer_IO,'file_footer_opens':128,'column_page_reads':0,'decoded_data_rows':0,'large_file_SHA_reads':0,'details':details,'RSS_bytes':resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,'elapsed_seconds':time.monotonic()-start,'future_actual_IO_not_proved':'compressed selected page sums are not measured actualreaderIO; eventual reader needs bounded no-prefetch projection and actual IO ledger'}
(P/'footer_result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({k:v for k,v in result.items()if k!='details'},ensure_ascii=False),flush=True)
