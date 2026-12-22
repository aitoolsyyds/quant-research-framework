"""Bind completed code/metadata outputs; never reads source financial data."""
import json,hashlib
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent;RUN=P.parents[1];ROOT=Path.cwd().resolve()
OLD=RUN/'阶段6计算正确性验收/D_财报月格适配实现_v1'
BENCH=RUN/'阶段6计算正确性验收/D_财报代表数值基准_v1'
def bind(path):
 p=Path(path);return {'path':str(p.resolve()),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()}
def write(name,obj):(P/name).write_text(json.dumps(obj,ensure_ascii=False,indent=2)+'\n')
e=json.loads((BENCH/'source_evidence.json').read_text());refs={};evidence={};issues=[]
for k,v in e.items():
 f=Path(v['binding']['path']);raw=f.read_bytes();assert hashlib.sha256(raw).hexdigest()==v['binding']['sha256'];lines=raw.decode().splitlines();end=min(v['line_end'],len(lines))
 if end!=v['line_end']:issues.append({'id':'D6V2-SOURCE-LOCATOR-001','scope':k,'observed':'Old source_evidence line_end150 exceeds actual 147-line frozen file','disposition':'Current evidence references actual lines127..147; original file/evidence unchanged; no numerical effect','status':'CORRECTED_LOCAL_LOCATOR_ONLY'})
 evidence[k]={'binding':v['binding'],'line_start':v['line_start'],'line_end':end,'old_evidence_requested_end':v['line_end'],'lines':[{'line':n,'text':lines[n-1]}for n in range(v['line_start'],end+1)]};refs[str(f)]=v['binding']
write('source_code_evidence.json',evidence)
b=json.loads((P/'interface_binding.json').read_text());inputs=list(refs.values())+b['bound_code']+[b['asset_unit_contract'],b['registry'],b['stage5_approval']]+[bind(OLD/x)for x in ['adapter.py','test.log','test_adapter.py','PAUSED.json']]+[bind(RUN.parent/'中控/新中控接手_2026-12-01/新顺序Goal执行合同_归档演算并行_v2.json')]
unique={x['path']:x for x in inputs}
for x in unique.values():assert bind(x['path'])==x
write('input_manifest.json',{'status':'PINNED_CODE_METADATA_ONLY_NO_SOURCE_BODY_HASH','inputs':list(unique.values()),'source_body_reads':0})
plan=json.loads((P/'bounded_read_plan.json').read_text());assert bind(plan['state']['path'])==plan['state'] and bind(plan['spec']['path'])==plan['spec']
checks=json.loads((P/'fixture_results.json').read_text());assert checks['check_count']==121 and all(x['pass']for x in checks['checks'])
commands=[]
for script,log,session,count in [('test_adapter.py','test_attempt1.log',37957,93),('metadata_preflight.py','preflight_attempt1.log',33871,None),('test_adapter.py','test_attempt2.log',None,121),('metadata_preflight.py','preflight_attempt2.log',97256,None)]:
 commands.append({'command':str(ROOT/'.venv-qlib/bin/python')+' -B '+str(P/script),'log':log,'exit':0,'tool_session_id':session,'check_count':count})
write('execution_record.json',{'status':'FINISHED_METADATA_ARTIFICIAL_ONLY','commands':commands,'real_factor_PID':None,'PID_note':'No real-factor/body run started; completed tool sessions recorded, process PID not invented','test_runtime':'Python3.12.6/PyArrow26.0.1 inproject .venv-qlib','old_failure':{'path':str(OLD/'test.log'),'exit':1,'error':'SyntaxError x.__dict__for; newdirectory fixed; old bytes preserved'},'finalize_first_attempt':'read source locator past147-line file caused IndexError; corrected locator only; not numerical test failure'})
issues.append({'id':'D6V2-IO-001','status':'WAIT_CONTROLLER_SCOPE_OR_EXISTING_LOCATOR','observed':'idealunion candidate528RG/3240442physicalrows exceeds100000; uncompressedprojected columnbytes185557242 also not128MiB totaldecode proof','effect':'No actualfinancialbodyreadorfeaturevalue','next':'provideacceptedlocatorthennarrowRGunion, or authorizeexplicitboundedonce-onlylargerprojection;no reselectionorrawscanbythisbatch'})
write('issues.json',issues)
progress={'version':'D.financial-real-adapter.2','status':'PASS_METADATA_GUARD_AND_ARTIFICIAL_MONTHGRID_WAIT_SCOPE_REAL_BODY','at_utc':datetime.now(timezone.utc).isoformat(),'manual_fixture_checks':121,'actual_guard_positive':2,'actual_guard_unknown_role_negative':2,'real_source_body_rows':0,'actual_security_feature_values':0,'scores_labels_IC':0,'physical_rows_budget':100000,'ideal_single_scan_physical_rows':3240442,'real_body_gate':'WAIT_CONTROLLER_SCOPE_OR_ACCEPTED_PHYSICAL_LOCATOR','old_tasks_auto_resumed':False,'real_factor_PID':None}
write('progress.json',progress)
manifest={'status':progress['status'],'version':progress['version'],'files':[bind(f)for f in sorted(P.iterdir())if f.is_file()and f.name!='manifest.json'],'controller_acceptance':'PENDING','scope':'metadata+artificialonly; actualguardnotmockallow; realbodygatedbyphysicalbudget'}
write('manifest.json',manifest)
print(json.dumps({'status':progress['status'],'checks':121,'bound_inputs':len(unique),'output_files':len(manifest['files'])}))
