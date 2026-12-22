from pathlib import Path
import importlib.util,json
H=Path(__file__).resolve().parent;s=importlib.util.spec_from_file_location('_queue_metadata_test',H/'run.py');m=importlib.util.module_from_spec(s);s.loader.exec_module(m)
p=json.loads((H/'PLAN.json').read_text());rows=p['scopes'];assert len(rows)==64==len({(r['bucket'],r['year'])for r in rows})==len({r['write_path']for r in rows})
assert all(r['bucket']not in[8,27,30,44]for r in rows)
old=json.loads((m.G/'technical_generic_expected_eight_queue_v1/PLAN.json').read_text())['scopes'][0];assert m.verify(old)['samples']==old['sample_cases']
for k,v in [('bucket',8),('year','2025'),('write_path',str(m.G/'wrong_namespace2_owner'))]:
 bad=old|{k:v}
 try:m.verify(bad)
 except AssertionError:pass
 else:raise AssertionError('BAD_SCOPE_NOT_REJECTED:'+k)
print(json.dumps(dict(status='METADATA_SCOPE_OWNER_NAMESPACE_NEGATIVES_AND_REAL_EXISTING_POSITIVE_PASSED',scopes=64,formula_calls=0)))
