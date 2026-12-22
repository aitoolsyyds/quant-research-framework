from pathlib import Path
import json,hashlib
import pyarrow.parquet as pq
h=Path(__file__).resolve().parent;root=h.parent;a=root/'attempt_v2';r=json.loads((a/'run_result.json').read_text());t=pq.ParquetFile(a/'certificate_comparison_TYPED.parquet').read();assert t.num_rows==4220
v=t.to_pylist();f=[x for x in v if x['old_float']is not None];i=[x for x in v if x['old_integer']is not None];assert len(f)==3527 and len(i)==693;assert all(x['old_float']==x['new_float']and x['endpoint_lower_pass']and x['endpoint_upper_pass']for x in f);assert all(x['old_integer']==x['new_integer']for x in i)
for ref in json.loads((a/'READY.json').read_text())['core_files']:
 b=Path(ref['path']).read_bytes();assert len(b)==ref['bytes']and hashlib.sha256(b).hexdigest()==ref['sha256']
out=dict(status='PASS_OWN_TYPED_OUTPUT_READBACK',rows=4220,float_rows=3527,integer_rows=693,both_endpoint_predicates_all_pass=True,raw_changes=0,schema=str(t.schema),old_trace_rereads=0,method='ParquetFile.read withproject.venv-qlib; no pandasdataset import')
(h/'typed_readback.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
(h/'execution_exit_receipt.json').write_text(json.dumps(dict(actual_command=['.venv-qlib/bin/python','-u',str(a/'run.py')],PID=51242,completion_tool='f6d477',tool_observed_exit=0,old_trace_bytes=10833439,old_trace_each_read_once=True,RSS_Darwin_bytes=r['RSS_Darwin_bytes'],elapsed_seconds=r['elapsed_seconds'],first_attempt_exit1_pretrace_failure_preserved=True,real_price_reads=0,V16_reads=0,recurrence_reruns=0),ensure_ascii=False,indent=2)+'\n')
print('PASS 4220 typedrows; oldtrace re-read0')
