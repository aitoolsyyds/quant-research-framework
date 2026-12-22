from pathlib import Path
import json
import pyarrow as pa
import pyarrow.parquet as pq
import reader
H=Path(__file__).resolve().parent;F=H/'reader_fixture';(F/'production').mkdir(parents=True,exist_ok=True);p=F/'listed.parquet';pq.write_table(pa.table({'x':[1,2,3]}),p);junk=F/'failed_attempt.parquet';pq.write_table(pa.table({'x':[999]}),junk);s=p.stat();ref={'path':str(p),'bytes':s.st_size,'mtime_ns':s.st_mtime_ns};state={'complete':False,'buckets':{'0':{'state':'COMPLETE','daily':ref,'source_parts':[ref]}}};sp=F/'production/state.json';sp.write_text(json.dumps(state));reader.H=F
try:reader.read_inputs('daily',0,['x'],limit=2)
except RuntimeError as e:assert str(e)=='CACHE_NOT_COMPLETE'
else:raise AssertionError('partial silently allowed')
r=reader.read_inputs('daily',0,['x'],allow_partial=True,limit=2);assert r['x'].to_pylist()==[1,2]
try:reader.read_inputs('daily',0,['x'],allow_partial=True,max_bytes=1)
except RuntimeError as e:assert str(e)=='READ_MATERIALIZATION_BYTES_LIMIT'
else:raise AssertionError('unbounded materialization')
state['complete']=True;sp.write_text(json.dumps(state));r=reader.read_inputs('daily',0,['x'],limit=4);assert r['x'].to_pylist()==[1,2,3]
(H/'reader_gate_tests.json').write_text(json.dumps({'partial_default_rejected':True,'explicit_partial_complete_bucket_allowed':True,'failed_attempt_not_read':True,'row_limit_applied':True,'byte_limit_rejected':True,'complete_scope_read':True,'real_source_reads':0},indent=2)+'\n');print('READER_GATES_PASS')
