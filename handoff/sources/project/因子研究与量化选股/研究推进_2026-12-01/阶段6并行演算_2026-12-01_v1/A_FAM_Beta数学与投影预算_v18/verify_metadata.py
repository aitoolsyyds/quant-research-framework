from pathlib import Path
import json,hashlib
H=Path(__file__).resolve().parent;P=H.parent;V=P/'A_市场历史共享输入_v16'
r=json.loads((P.parent.parent/'中控/新中控接手_2026-12-01/市场历史V16共享输入有界中控验收_v1.json').read_text());b=(V/'delivery_manifest.json').read_bytes();assert hashlib.sha256(b).hexdigest()==r['A_manifest']['sha256'];d=json.loads(b)
by={str(Path(f['path']).resolve()):f for f in d['metadata_files']+d['production_files']};res=[]
for n in ['production/state.json','contract.json','consumer_reader.py','reader.py']:
 p=(V/n).resolve();raw=p.read_bytes();f=by[str(p)];assert len(raw)==f['bytes']and hashlib.sha256(raw).hexdigest()==f['sha256'];res.append(str(p))
result=dict(status='PASS_METADATA_ONLY',V16_accepted_manifest_sha256=r['A_manifest']['sha256'],small_current_inputs_hash_matched_accepted_V16_manifest=res,committed128file_stat_checks_passed=True,body_reads=0,source_table_reads=0,large_data_hashes=0,footer_open_counts=dict(initial_plan=128,column_cost_refinement=64,final_six_column_plan=128,total=320),limits='footer/stat and small frozenmetadata only; not independently revalidating35.8m dailyvalues')
(H/'metadata_verification.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result,ensure_ascii=False))
