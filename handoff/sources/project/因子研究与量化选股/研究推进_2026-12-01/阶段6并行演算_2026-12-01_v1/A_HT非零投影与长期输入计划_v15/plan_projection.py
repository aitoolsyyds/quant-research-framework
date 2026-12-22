"""Footer-only planning. Does not read any Parquet column body or execute a factor."""
from pathlib import Path
import json,hashlib,datetime
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent;P=H.parent.parent;B=P/'B_数据适配/full_daily_v1/store';M=json.loads((B/'manifest.json').read_text());columns=['permaticker','date','closeadj','closeunadj','source_row_id','field_issue_mask','available_at'];parts=[]
for rec in M['partitions']:
 p=Path(rec['path']);st=p.stat();f=pq.ParquetFile(p);names=f.schema_arrow.names;groups=[]
 for g in range(f.metadata.num_row_groups):
  rg=f.metadata.row_group(g);stats=rg.column(names.index('date')).statistics;lo=str(stats.min)if stats and stats.has_min_max else None;hi=str(stats.max)if stats and stats.has_min_max else None
  match_nominal=not(lo and hi and(hi<'2020-06-01'or lo>'2020-12-31'));match_tail=not(lo and hi and(hi<'1997-12-31'or lo>'2020-12-31'));compressed=sum(rg.column(names.index(c)).total_compressed_size for c in columns);uncompressed=sum(rg.column(names.index(c)).total_uncompressed_size for c in columns)
  groups.append({'row_group':g,'rows':rg.num_rows,'date_min':lo,'date_max':hi,'nominal_202006_202012_overlap':match_nominal,'tail_fullvendor_to202012_overlap':match_tail,'projected_compressed_column_bytes':compressed,'projected_uncompressed_column_bytes':uncompressed})
 assert(p.stat().st_size,p.stat().st_mtime_ns)==(st.st_size,st.st_mtime_ns)
 parts.append({'bucket':rec['bucket'],'path':str(p),'bytes':st.st_size,'mtime_ns':st.st_mtime_ns,'rows':f.metadata.num_rows,'row_groups':groups,'footer_only_body_reads':0})
summary={'files':len(parts),'row_groups':sum(len(x['row_groups'])for x in parts),'physical_rows_upper_bound':sum(x['rows']for x in parts),'columns':columns,'projected_compressed_bytes_upper_bound':sum(g['projected_compressed_column_bytes']for p in parts for g in p['row_groups']),'max_bucket_projected_uncompressed_bytes':max(sum(g['projected_uncompressed_column_bytes']for g in p['row_groups'])for p in parts),'max_bucket_rows':max(x['rows']for x in parts),'nominal_overlap_RGs':sum(g['nominal_202006_202012_overlap']for p in parts for g in p['row_groups']),'tail_overlap_RGs':sum(g['tail_fullvendor_to202012_overlap']for p in parts for g in p['row_groups'])}
(H/'historical_shared_projection_footer_plan.json').write_text(json.dumps({'status':'PLANNED_NOT_AUTHORIZED_OR_RUN','summary':summary,'parts':parts,'source_column_body_reads':0,'source_huge_file_rehashes':0},ensure_ascii=False,indent=2)+'\n');print(json.dumps(summary),flush=True)
