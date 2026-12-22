"""Local behavior verification and readback only; no factor research or label generation."""
from pathlib import Path
from decimal import Decimal
import hashlib,json,subprocess,sys
HERE=Path(__file__).resolve().parent
BASE=HERE.parents[3]
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()
def write(name,value):(HERE/name).write_text(json.dumps(value,ensure_ascii=False,indent=2,allow_nan=False)+'\n')
# Test fixtures are program-mechanism examples, never research market data.
result=subprocess.run([sys.executable,str(HERE/'test_patch.py')],capture_output=True,text=True)
(HERE/'patched_test.log').write_text(result.stdout+result.stderr)
if result.returncode:raise SystemExit(result.returncode)
rights_path=BASE/'因子研究与量化选股/研究数据/Sharadar研究适用性审查_2026-12-01/rights_support_v1/rights_units_v1.json'
rights=json.loads(rights_path.read_text());checks=[]
for right in rights:
 if right['right_components']['type']!='cash_right':continue
 nominal=Decimal(str(right['nominal_cash_USD_per_event_target_share']))
 factor=Decimal(str(right['target_future_split_factor']))
 recorded=Decimal(str(right['cash_USD_per_snapshot_target_unit']))
 calculated=nominal/factor
 if abs(calculated-recorded)>Decimal('0.000000000001'):raise AssertionError(right['security_id'])
 checks.append({'security_id':right['security_id'],'event_date':right['economic_event_date'],'nominal_cash':str(nominal),'snapshot_factor':str(factor),'independent_decimal_cash':str(calculated),'recorded_cash':str(recorded),'status':'PASS','source_primary':right['source_primary']})
write('real_cash_unit_checks.json',{'status':'PASS_cash_entitlement_unit_arithmetic_only','source_path':str(rights_path),'source_sha256':digest(rights_path),'checks':checks,'not_verified':['actual entry open','dividends in complete holding interval','full economic wealth or label','current B purpose acceptance'],'return_or_labels_generated':False})
# Old review deliverables remain fixed, as do old sources.
original=json.loads((HERE.parent/'output_manifest.json').read_text())
assert all(digest(Path(r['path']))==r['sha256'] for r in original['files'])
legacy=json.loads((HERE/'legacy_source_receipts.json').read_text())
assert all(digest(Path(r['path']))==r['sha256'] for r in legacy)
write('behavior_checks.json',{'status':'PASS_local_patch_behavior_only','tests':14,'subprocess_exit_code':result.returncode,'test_log':str(HERE/'patched_test.log'),'baseline_log':str(HERE/'baseline_test.log'),'buyer_route_before_log':str(HERE/'buyer_route_before.log'),'baseline_result':'2 regression methods fail; invalid dividend 5 subcases and unit error 1 subcase wrongly accepted; 9 then-existing facade tests skipped','old_review_files_unchanged':True,'pinned_legacy_sources_unchanged':True,'cash_cases_checked':len(checks),'checks':['missing/negative/nonfinite dividend remains isolated under cash right','global/action/right unit errors remain isolated','valid cash + dividend arithmetic and fixed exit preserved','unknown CVR, unresolved exception, acquisitionof remain isolated','same event-day entry not a pre-event holder','future input fields and unavailable/naive signal clock rejected','signed score direction applied once via legacy scorer','native security ID preserved','outside/old/symlink output rejected and existing output not overwritten','large explicit input rejected before read/hash','tampered small input hash rejected','CLI score writes fresh output; future-label input creates no output','bound wealth run creates no labels or evaluator results','buyer role requires bound B evidence; exact action/role/unit routing; same-day other actions retained'],'not_run':['full-period wealth','IC/group-return/backtest','training model','final historical reveal']})
manifest={'status':'PASS_RUNNABLE_LOCAL_PATCH_ONLY','version':'implementation_v1','output_directory':str(HERE),'legacy_reuse':'verbatim AST-selected pure definitions; old modules not imported; no source loaders copied','source_definitions':legacy,'patches':{'C01':'explicit fresh output root confined to implementation_v1; explicit bounded input refs','C02':'sticky dividend/unit/rights-exception isolation before legacy cash restoration','C03':'B evidence/controller refs required; exact acquisitionof + typed role + marketcap units only; target acquisitionby retained for rights route','C04':'hash explicit <=2MB local inputs only; reject >1000 row frames; no dataset discovery or inherited big-table hashing','C05':'fixed_recipe_review_no_training','C06':'member count change is not portfolio weight turnover'},'commands':{'verify':f'{sys.executable} {HERE}/verify_patch.py','cli':f'{sys.executable} {HERE}/patch.py --contract /ABSOLUTE/small_contract.json --output-root {HERE}/runs --output {HERE}/runs/NEW_RUN_ID'},'limits':['bounded local candidate wealth/scoring only, not production framework','unit contract must be supplied from independently accepted B adapter; string match does not certify provider semantics','quotes/actions refer to same snapshot; raw provider tables require adapter, never silently normalized here','no labels generated, no controller freeze, no result reveal'],'environment':{'python':sys.version,'executable':sys.executable},'files':[{'path':str(p),'bytes':p.stat().st_size,'sha256':digest(p)} for p in sorted(HERE.iterdir()) if p.is_file() and p.name!='runnable_patch_manifest.json']}
write('runnable_patch_manifest.json',manifest)
print(json.dumps({'status':manifest['status'],'tests':14,'cash_unit_cases':len(checks),'old_review_unchanged':True},ensure_ascii=False))
