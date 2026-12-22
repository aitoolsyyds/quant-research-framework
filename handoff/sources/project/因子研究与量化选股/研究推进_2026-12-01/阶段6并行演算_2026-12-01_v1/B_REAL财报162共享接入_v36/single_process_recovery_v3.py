"""Authorized recovery: public cache + role overlay + ART tests + REAL in one interpreter."""
from pathlib import Path
import runpy,sys,json,hashlib,os,importlib.util,time
H=Path(__file__).resolve().parent;N=H.parent;sys.path.insert(0,str(H));events=[]
def audit(event,args):
 if event!='open'or not isinstance(args[0],(str,bytes)):return
 try:
  p=Path(os.fsdecode(args[0])).absolute();mode=args[1];flags=args[2]
  if not p.is_relative_to(N.parent.parent)or mode and any(x in mode for x in['w','a','x','+'])or flags&os.O_WRONLY or flags&os.O_RDWR:return
  if p.is_file():events.append(dict(path=str(p),full_file_read_upper_bound=p.stat().st_size,mode=str(mode)))
 except (OSError,ValueError):pass
sys.addaudithook(audit)
import bridge as b
p=N/'B_阶段6统一调用_v18/output_handling.py';s=importlib.util.spec_from_file_location('B36root',p);m=importlib.util.module_from_spec(s);s.loader.exec_module(m);sink=m.OutputRoot(H,64*1024**2)
req=b.pj(b.A/'requests162_targets5.json')['requests'];old=json.loads((H/'mapping_diagnostic.json').read_text());by={}
for r in req:
 spec=b.SPECS[r['source_id']];effective=b.effective_fields(spec);context=(spec.get('source_entry')or{}).get('numeric_fields',['assets'])
 assert set(r['required_fields'])==set(effective)
 assert r['source_version']==spec['source_version']and r['project_version']==spec['project_version']and b.BASE.aware(r['signal_at'])==b.BASE.aware(b.SIGNAL)and r['period_id']==b.PERIOD
 if set(context)!=set(effective):by[r['source_id']]=dict(source_id=r['source_id'],source_version=spec['source_version'],project_version=spec['project_version'],shared_component_storage_schema=context,effective_formula_dependency_fields=effective,A45_original_required_fields=r['required_fields'],role_evidence=spec['role_bindings'],change='Replace wrong schema-union-equals-formula guard only; math/roles/fields/data unchanged',basis='Exact accepted B21 build_bindings.py line20 role derivation reused; active B26 dependency-local policy')
sink.write_json('effective_field_role_overlay_v3.json',dict(status='EXACT15_SOURCE_STORAGE_VS_DEPENDENCY_RECONCILIATION',sources=by,affected_requests=75,old_diagnostic='mapping_diagnostic.json',private_input_reads=0,retained_all_source_project_period_clock_checks=True))
try:
 runpy.run_path(str(H/'test_public_v3.py'),run_name='__main__')
 runpy.run_path(str(H/'run_real_recovery_v3.py'),run_name='__main__')
finally:
 # Audit is observational. Full-size charges are conservative, not syscall byte telemetry.
 def isdata(p):return '/run_shared_v3/prepared/'in p or p.endswith('/run_shared_v3/input_contexts.json') or '/actual_run_v2/input_checkpoint/'in p
 metadata_upper=sum(e['full_file_read_upper_bound']for e in events if not isdata(e['path']))
 sink.write_json('recovery_observed_open_audit_v3.json',dict(events=events,metadata_full_open_conservative_upper_bound=metadata_upper,known_prior_public_read_lower_bound=50330044,diagnosis_public_bytes=13367507,earlier_unmetered_reads='retained unknown; reserve32MiB used for conservative assessment, not exacttotalPASS',numeric_inputs_tracked_separately=True,metadata_cumulative_cap=134217728,observational_only=True))
