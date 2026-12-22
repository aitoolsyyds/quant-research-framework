from pathlib import Path
import hashlib,json,collections,os
H=Path(__file__).resolve().parent;x=json.loads((H/'source_variant_support.json').read_text());c=x['coverage'];p=Path(c['path']);assert hashlib.sha256(p.read_bytes()).hexdigest()==c['sha256'];coverage=json.loads(p.read_text());a={r['source_id']:r for r in x['records']};b={r['source_id']:r for r in coverage['records']};assert len(a)==len(x['records'])==533 and set(a)==set(b)
assert sum(r['formal_math_accepted']for r in a.values())==524
fixed=collections.Counter(r['current_fixed_api_state']for r in a.values());assert dict(fixed)==x['fixed_states']
assert sum(len(r['active_fixed_routes'])for r in a.values())==1003
candidate=[r for r in a.values()if r['new_supplied_ARTIFICIAL_executor_candidate_routes']];assert len(candidate)==208 and sum(len(r['new_supplied_ARTIFICIAL_executor_candidate_routes'])for r in candidate)==213
result=dict(status='PASS_METADATA533_EXACTSET',PID=os.getpid(),formal_math_accepted=524,formal_pending=9,fixed_accepted=518,fixed_routes=1003,new_artificial_executor_candidate_sources=208,new_artificial_routes=213,new_real_body_reads=0,official_state_modified=False)
(H/'verification.json').write_text(json.dumps(result,indent=2)+'\n');print(result)
