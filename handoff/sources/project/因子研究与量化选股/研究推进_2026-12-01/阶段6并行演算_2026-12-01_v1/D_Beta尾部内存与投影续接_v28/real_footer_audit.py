"""Real committed-spool FOOTERS ONLY. Never read column pages/hash full facts."""
import sys
sys.dont_write_bytecode=True
from pathlib import Path
import json,time,resource,hashlib,tracemalloc
import pyarrow as pa
from footer_reader import RawFooterReader
HERE=Path(__file__).resolve().parent;D27=HERE.parent/'D_Beta全范围实际runner_v27';run=D27/'runs/beta_real_full16969_v27_run1';index_path=D27/'failure_handoff_v1/shared_projection_manifest.json';index=json.loads(index_path.read_text());parts=index['files'];reader=RawFooterReader([x['path']for x in parts],parsed_limit=4);start=time.monotonic();cpu=time.process_time();tracemalloc.start();records=[];peak=0;rows=0;groups=0
for i,p in enumerate(parts):
    path=Path(p['path']);st=path.stat();assert(st.st_size,st.st_mtime_ns)==(p['bytes'],p['mtime_ns'])
    md=reader.metadata(path);assert md.num_rows==p['rows']and md.num_row_groups==len(p['partitions']);current=[]
    for j,sub in enumerate(p['partitions']):
        rg=md.row_group(j);assert rg.num_rows==sub['rows'];assert all(rg.column(k).statistics is None for k in range(rg.num_columns));current.append(rg.num_rows)
    schema={f.name:str(f.type)for f in md.schema.to_arrow_schema()};assert schema==index['schema']
    records.append({'key':p['key'],'path':str(path),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'rows':md.num_rows,'row_groups':md.num_row_groups,'footer_bytes':reader.read_ranges[-1]['bytes'],'footer_sha256':reader.read_ranges[-1]['footer_sha256'],'metadata_read_ranges':reader.read_ranges[-1]['ranges'],'footer_start':reader.read_ranges[-1]['footer_start']});rows+=md.num_rows;groups+=md.num_row_groups;peak=max(peak,resource.getrusage(resource.RUSAGE_SELF).ru_maxrss*(1 if sys.platform=='darwin'else 1024))
    if peak>1073741824:raise MemoryError('RSS_CAP_METADATA_AUDIT')
result={'status':'PASS_REAL_SPOOL_METADATA_ONLY','files':len(parts),'rows':rows,'row_groups':groups,'reader':reader.report(),'observed_RSS_highwater':peak,'python_traced_peak':tracemalloc.get_traced_memory()[1],'Arrow_allocated_current':pa.total_allocated_bytes(),'wall_seconds':time.monotonic()-start,'CPU_seconds':time.process_time()-cpu,'column_page_bytes':0,'whole_spool_hash_bytes':0,'original_source_reads':0,'input_index':{'path':str(index_path),'bytes':index_path.stat().st_size,'sha256':hashlib.sha256(index_path.read_bytes()).hexdigest()},'records':records,'IO_scope':'Exactlyheader4+trailer8+footerlen perfile; all ranges insideheader/footer, no default64KiBprefetch'}
(HERE/'real_footer_audit.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps({k:v for k,v in result.items()if k!='records'},ensure_ascii=False))
