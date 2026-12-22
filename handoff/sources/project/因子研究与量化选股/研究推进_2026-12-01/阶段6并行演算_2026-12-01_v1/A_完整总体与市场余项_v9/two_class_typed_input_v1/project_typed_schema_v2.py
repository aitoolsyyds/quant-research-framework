"""Lossless packet schema projection only; never reopens source typed buckets."""
from pathlib import Path
import json,hashlib
import pyarrow as pa
import pyarrow.parquet as pq
H=Path(__file__).resolve().parent

def pin(p):return {'path':str(p),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def main():
    manifest=json.loads((H/'input_manifest.json').read_text());out=[]
    explicit={'native_security_id':pa.int64(),'session_date':pa.date32(),'date':pa.date32(),'closeadj':pa.float64(),'source_observation_present':pa.bool_(),'input_status':pa.string(),'field_issue_mask':pa.uint16(),'parquet_physical_ordinal':pa.int64(),'source_row_group':pa.int32(),'source_row_offset':pa.int64(),'assumed_available_at':pa.timestamp('ns','UTC'),'published_at':pa.timestamp('ns','UTC'),'available_at':pa.timestamp('ns','UTC'),'source_file_id':pa.string(),'source_snapshot_id':pa.string(),'candidate_native_security_id':pa.int64(),'ordinary_observation_ready':pa.bool_(),'quarantine_reason':pa.string(),'purpose_closeadj_quality_ready':pa.bool_(),'native_key_state':pa.string(),'security_id':pa.string(),'ticker':pa.string(),'availability_model_id':pa.string(),'source_lastupdated_date':pa.date32()}
    for key,name in [('output','two_class_month_window_grid_typed_REAL_v2.parquet'),('observed_output','observed_closeadj_typed_REAL_v2.parquet')]:
        b=manifest[key];assert pin(Path(b['path']))==b;t=pq.read_table(b['path']);schema=pa.schema([(n,explicit[n])for n in t.column_names]);typed=t.cast(schema,safe=True)
        for n in t.column_names:assert t[n].to_pylist()==typed[n].to_pylist(),n
        p=H/name;assert not p.exists(),'NO_SCHEMA_REPLAY';pq.write_table(typed,p,compression='zstd');out.append({'role':key,'parent':b,'output':pin(p),'rows':len(t),'schema':str(schema),'all_column_values_equal_before_after':True})
    r={'status':'LOSSLESS_EXPLICIT_TYPED_PACKET_VIEW_READY','source_input_manifest':pin(H/'input_manifest.json'),'outputs':out,'reason':'Python-row packet inference gave null-only fields ArrowNull and timezone timestamps defaultus. ExplicitnsUTC/bool/int types restore originalG2contract precision without valuechange.','unknown_published_available_staysNULL':True,'source_body_reads':0,'factor_calculations':0,'controller_signoff':None}
    (H/'current_input_handoff_v2.json').write_text(json.dumps(r,ensure_ascii=False,indent=2)+'\n');print('PASS exacttypedviews',[(x['role'],x['rows'])for x in out])
if __name__=='__main__':main()
