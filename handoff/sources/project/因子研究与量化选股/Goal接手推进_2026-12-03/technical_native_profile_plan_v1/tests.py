"""Only argv/metadata/AST fixtures; original native subprocess never starts."""
from pathlib import Path
import ast,json,importlib.util
import run as r
HERE=r.HERE
p=json.loads((HERE/'PLAN.json').read_bytes());own=Path(p['selected_scope']['write_path']);argv=r.profile_argv(own,p['native']);assert argv[3:7]==['-m','cProfile','-o',str(HERE/'native_compute.pstats')] and argv[-3:]==[str(own/'recover.py'),'compute','198376_segment001'];assert len(p['target_dates'])==38 and p['native_keys']==12008 and p['native_samples']==8 and p['native_blocks']==10
# Build the actual original phase AST with its exact two substitutions, without executing a subprocess.
source=r.SOURCE;raw=source.read_text();node=next(n for n in ast.parse(raw).body if isinstance(n,ast.FunctionDef) and n.name=='phase');code=ast.get_source_segment(raw,node);assert code.count("cap=(3 if kind=='compute' else 2)*(1<<30)")==1
command=next(n for n in ast.parse(code).body[0].body if isinstance(n,ast.Assign) and any(isinstance(t,ast.Name) and t.id=='command' for t in n.targets));statement=ast.get_source_segment(code,command);assert code.count(statement)==1
modified=code.replace("cap=(3 if kind=='compute' else 2)*(1<<30)",'cap=1<<30').replace(statement,'command=PROFILE_ARGV');assert modified.replace('cap=1<<30',"cap=(3 if kind=='compute' else 2)*(1<<30)").replace('command=PROFILE_ARGV',statement)==code
# Static original collector contract accepts the same recover/kind/task suffix; no evidence relaxation.
collector=HERE.parent/'technical_bucketyear_collection_v1/collect.py';ct=collector.read_text();assert "launch['argv'][-2:]==[kind,task]" in ct and "Path(launch['argv'][-3])==root/'recover.py'" in ct
assert not own.exists() and not (HERE/'native_compute.pstats').exists();assert p['profile_instrumented'] and p['math_or_tolerance_changed'] is False
result=dict(status='PROFILE_METADATA_ARGV_AND_EXACT_PHASE_DIFF_FIXTURES_PASSED',scope=[40,'2025'],native=198376,targets=38,keys=12008,samples=8,blocks=10,profile_argv=argv,original_phase_edited_sites=['rss cap reduced to1GiB','command explicit -m cProfile -o original recover suffix'],original_wait_timeout_log_identity_code_unchanged=True,collector_argv_suffix_contract_unchanged=True,native_subprocess_started=False,quote_reads=0,oracle_calls=0,production_calls=0,effects=False)
(HERE/'TEST_RESULTS.json').write_text(json.dumps(result,ensure_ascii=False,indent=2)+'\n');print(json.dumps(result))
