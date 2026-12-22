"""Readback and evidence binding only; no source-table read or model run."""
import ast,json,sys,subprocess,shutil
from datetime import datetime,timezone
from pathlib import Path
import pandas as pd
import pyarrow.parquet as pq
from prepare import OUT,ROOT,write,binding

def main():
 now=datetime.now(timezone.utc).isoformat();tests=json.loads((OUT/'boundary_and_mechanism_checks.json').read_text());status=json.loads((OUT/'coverage_and_status.json').read_text());footers=json.loads((OUT/'source_footers.json').read_text())
 assert tests['status']=='PASS' and tests['count']==34 and all(c['pass'] for c in tests['checks'])
 assert status['candidate_entries']==413 and status['financial_required_fields']==58 and status['actual_scanned_numeric_fields']==60
 for p in OUT.glob('*.py'):ast.parse(p.read_text(),filename=str(p))
 for p in OUT.glob('*.json'):json.loads(p.read_text())
 for table,v in footers.items():
  p=Path(v['path']);f=pq.ParquetFile(p);assert p.stat().st_size==v['bytes'] and p.stat().st_mtime_ns==v['mtime_ns'] and f.metadata.num_rows==v['rows']
 demand=json.loads((OUT/'entry_demand.json').read_text());uses=json.loads((OUT/'entry_use_readiness.json').read_text());assert len({e['source_id'] for e in demand})==413 and {e['source_id']for e in demand}=={e['source_id']for e in uses}
 cov=pd.read_csv(OUT/'field_dimension_summary.csv')
 counts={'ARQ':687011,'ARY':187060,'ART':693757,'MRQ':724616,'MRY':203880,'MRT':744118}
 for dim,n in counts.items():
  part=cov.loc[cov.table.eq('fundamentals') & cov.dimension.eq(dim)];assert len(part)==60 and part.rows.eq(n).all();assert (part.missing+part.parse_failure+part.nonfinite+part.valid).eq(part.rows).all()
 # No broad process kill. Inspect only exact owned task paths and recorded native PID.
 processes=subprocess.check_output(['ps','-axo','pid,ppid,comm,args'],text=True,errors='replace').splitlines();owned=[];native=[]
 for line in processes[1:]:
  parts=line.strip().split(None,3)
  if len(parts)<4:continue
  pid,ppid,comm,args=parts
  if 'Python' in comm or 'python' in comm.lower():
   if 'D_财报持仓/' in args and any('/'+n in args for n in ['scan.py','checks.py']):owned.append(line)
  if pid=='86206':native.append(line)
 assert not owned,'owned computation still running'
 if not (OUT/'task_scope_initial.json').exists():shutil.copyfile(OUT/'task_scope.json',OUT/'task_scope_initial.json')
 scope=json.loads((OUT/'task_scope.json').read_text());scope.update(status='PARTIAL_DELIVERED_WAIT_CONTROLLER',completed_at_utc=now,official_stage_transition_authorized=False);write('task_scope.json',scope)
 write('execution_receipt.json',{'version':'D5.1','status':'PARTIAL_DELIVERED_WAIT_CONTROLLER','completed_at_utc':now,'cwd':str(ROOT),'runs':[{'entry':'prepare.py','exit_code':0},{'entry':'scan.py','exec_session':75471,'pid':86054,'exit_code':0,'source_scans':1,'checkpoints':33},{'entry':'checks.py initial','exec_session':27288,'exit_code':1,'reason':'official calendar close column versus reusable close_at column','failure_retained':'checks_calendar_adapter_failure.log'},{'entry':'checks.py after column mapping','exec_session':98962,'exit_code':0,'checks':33,'log':'checks_33_pass.log'},{'entry':'checks.py final minimum-history guard','exec_session':55213,'exit_code':0,'checks':34,'log':'checks.log'},{'entry':'diagnose.py','exit_code':0,'source_scan':False},{'entry':'build_report.py','exit_code':0,'source_scan':False},{'entry':'Gemini prompt-only public semantics','job':'9cb1775a-7a04-4d3a-92ec-3e51715c1505','native_session':'6c2a9fe0-3b7c-457f-9072-9aaef4949159','pid':86206,'exit_code':0,'requested_model':'gemini-4-neon-low','observed_model':None,'native_account':'contact.invalid','tool_trace':[]}],'readback':['all JSON parsed','all Python syntax parsed without bytecode','413 unique IDs preserved','58 demand fields including4 controls /60 scanned numeric columns reconciled','all6 dimensions60 fields each source row totals reconciled','all source footers/size/mtime unchanged','34/34 mechanism checks PASS'],'process_verification':{'method':'live ps -axo pid,ppid,comm,args; exact Python task scan/check paths + native child PID, not old state files','active_owned_computations':owned,'native_pid_current_rows':native,'result':'已核实无本任务活跃后台进程'},'preserved':'All old frozen D/A/B/C/control artifacts untouched; no full raw holdings/daily scan, factor/score/label/effect generation, download or paid API','finalizer_first_attempt':{'exit_code':1,'reason':'OS ps args contained invalidUTF8; fixed decoding replacement only for process inventory, not data','evidence':'finalize_failure_log.txt'},'resume_boundary':'Controller independent acceptance and exact same-stage new scope only; do not replay completed scans or resume old tasks'})
 write('change_log.json',{'authorization':'fresh controller D5 stage5 scope; replacementAGENTS updates2026-12-01','entries':[{'at_utc':now,'change':'New exclusive D5 technical package, does not replace formal controller state','evidence':['task_scope_initial.json','task_scope.json','input_manifest.json']},{'at_utc':now,'change':'Initial checks failed on calendar column name; preserved traceback; adapted close→close_at only in checks input','before':'checks_calendar_adapter_failure.log','after':'checks_33_pass.log'},{'at_utc':now,'change':'Made exact minimum report count explicit via validate_history; added3-contiguous-quarters rejection; no data rescan','before':'33 tests passed log','after':'34 tests in boundary_and_mechanism_checks.json'},{'at_utc':now,'change':'Classified source ME equation flags against actual displayed price resolution; kept initial1e-6 flags and all raw rows','evidence':['real_accounting_identity_checks.csv','ME_display_precision_diagnosis.json']},{'at_utc':now,'change':'51 sample annual/TTM-vs-quarter sum differences isolated for interchangeability; no price/financial row altered','evidence':'sample_anomaly_quarantine.json'},{'at_utc':now,'change':'Global latest rules adopted; known Beacon global record route acknowledged; no Beacon configuration/integration performed or claimed','evidence':'/Users/LOCAL_USER/Documents/项目/AI应用产出/全局项目治理/审阅与验收/Beacon本机配置与验收.md'}]})
 files=[p for p in sorted(OUT.rglob('*')) if p.is_file() and p.name!='output_manifest.json']
 write('output_manifest.json',{'version':'D5.1','created_at_utc':now,'status':'PARTIAL_WAIT_CONTROLLER','files':[binding(p) for p in files],'self_hash':'excluded to avoid recursive binding','large_source_hashes':'referenced historical audit receipts only; not recomputed','dependency_note':'global/controller mutable-state hashes bind state read at start, not assertion those files never change'})
 # Verify every new artifact hash after manifest write.
 manifest=json.loads((OUT/'output_manifest.json').read_text());assert all(binding(x['path'])==x for x in manifest['files'])
 print(json.dumps({'status':status['status'],'artifacts':len(files),'checks':tests['count'],'no_owned_background':not owned,'version':'D5.1'},ensure_ascii=False))
if __name__=='__main__':main()
