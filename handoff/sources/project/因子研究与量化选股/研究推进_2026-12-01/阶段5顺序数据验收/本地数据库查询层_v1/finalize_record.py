"""Write task-local persistent evidence; never update the controller's formal state."""
import hashlib,json,subprocess,os
from pathlib import Path
from datetime import datetime,timezone
P=Path(__file__).resolve().parent
plan=json.loads((P/'registration_plan.json').read_text())
v=json.loads((P/'validation.json').read_text())
now=datetime.now(timezone.utc).isoformat()
processes=[]
for line in subprocess.check_output(['ps','-axo','pid=,ppid=,comm=,args=']).decode('utf-8',errors='replace').splitlines():
    parts=line.split(None,3)
    if len(parts)==4 and 'python' in Path(parts[2]).name.lower() and str(P) in parts[3] and int(parts[0])!=os.getpid():
        processes.append(line.strip())
assert not processes
record={
 'version':'local-duckdb-query.1','recorded_at_utc':now,
 'controller_thread':'REF_REDACTED',
 'authorization':'Controller explicit actual local DB operation, stage5; exclusive directory; no factors/effects',
 'official_state':'Controller owns project formal ledger; this is task-local technical evidence, no Beacon integration claim',
 'commands':[
  {'argv':[str(P.parents[3]/'.venv-qlib/bin/python'),'-B',str(P/'make_decimal_fixture.py')],'exit':0},
  {'argv':[str(P.parents[3]/'.venv-qlib/bin/python'),'-B',str(P/'prepare_registration.py')],'result':'registration_plan persisted;14raw and4Acomplete; original stdout context-truncated; no retained full stdout/exit receipt claimed'},
  {'argv':[str(P.parents[2]/'研究数据/Sharadar全历史_2026-12-01/environment/.venv/bin/python'),'-B',str(P/'register.py')],'exit':0,'first_bytes':1323008,'final_bytes':1585152},
  {'argv':[str(P.parents[2]/'研究数据/Sharadar全历史_2026-12-01/environment/.venv/bin/python'),'-B',str(P/'validate.py')],'attempt1_exit':1,'attempt1_reason':'EXPLAIN whitespace assertion too strict; real filter and projection already pushed down','attempt2_exit':1,'attempt2_reason':'test hard-coded20 instead of19 wide fields; corrected using footer count','final_exit':0,'checks':71,'logs':['validation_attempt1.log','validation_attempt2.log','validation_final.log']},
  {'command':'query.py three real CLI subprocesses','exits':[0,2,2],'exact_argv_and_outputs':'cli_receipts.json'},
  {'command':'initial final-record process check','exit':1,'reason':'ps contained undecodable non-UTF8 process argv; no project state written; process inventory rerun with replacement decoding'}],
 'changes':[
  {'before':'No local persistent query DB','after':'raw14,typed3,candidate2,reference1,cleaned4,cleanedQA8,exact_source1 and metadata','reason':'Authorized query access without fact copies','evidence':'registered_views.sql;validation.json'},
  {'before':'Initial development DB lacked complete unit metadata','after':'B explicit units and A normalized-unit contracts in current DB','reason':'Do not infer economic unit from SQL type','retained_previous':'research_initial_development.duckdb'},
  {'before':'Native Decimal256 silently becomes DOUBLE','after':'19 normalized fields guarded with explicit error; raw exact source strings separate','reason':'Prevent precision loss; no second cleaning kernel','evidence':'decimal_probe.json'}],
 'issues':[
  {'id':'DB-EXACT-001','status':'LOCAL_GUARD_TESTED_UPSTREAM_EXACT_SQL_PENDING','impact':'19 normalized Decimal256 metric columns unavailable for exact SQL arithmetic','resolve':'A-approved normalized exact-string export or proven lossless narrower Decimal; suggestion pending approval'},
  {'id':'DB-A-001','status':'PENDING_A_COMPLETE_GENERATION','tables':list(plan['A']['pending']),'resolve':'A COMPLETE state and own committed whitelist; new reviewed query DB version'},
  {'id':'DB-PIT-001','status':'KNOWN_BOUNDARY','impact':'Query catalog does not establish historic publication or purpose eligibility'}],
 'background_processes':{'active':processes,'method':'Live ps -axo pid,ppid,comm,args, exact task path in Python argv; all execution calls foreground and returned','result':'已核实无本任务活跃后台进程'},
 'not_done':['No full14 cleaned claim','No factor/ratio/label/return/effect','No external model/data transfer','No A/B/C/control writes','No full fact scan/import or GB rehash','No service install'],
 'acceptance':'Executor prototype PASS; controller independent acceptance pending'}
(P/'execution_record.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
def bind(f):
    return {'path':str(f),'bytes':f.stat().st_size,'sha256':hashlib.sha256(f.read_bytes()).hexdigest()}
outputs=[bind(f)for f in sorted(P.iterdir())if f.is_file()and f.name!='manifest.json']
manifest={
 'version':'local-duckdb-query.1','status':'DELIVERED_PENDING_CONTROLLER_ACCEPTANCE','created_at_utc':now,
 'current_database':bind(P/'research.duckdb'),'superseded_development_database':bind(P/'research_initial_development.duckdb'),
 'query_environment':str((P.parents[2]/'研究数据/Sharadar全历史_2026-12-01/environment/.venv/bin/python').absolute()),
 'duckdb_version':'2.0.1','raw_tables':14,'raw_footer_rows':sum(x['rows']for x in plan['raw'].values()),
 'raw_source_hash_policy':'reuse prior audit parquet_sha256; current size/mtime/footer checked; no GB rehash',
 'typed_stock_fact_rows':45635360,'overlay_new_facts':0,
 'A_complete_tables':list(plan['A']['cleaned']),'A_pending_tables':list(plan['A']['pending']),
 'A_complete_rows':sum(x['source_rows']for x in plan['A']['cleaned'].values()),
 'unsupported_exact_sql_columns':19,'A_catalog_binding':plan['A']['catalog_binding'],
 'passed_validation_checks':71,'outputs':outputs,
 'source_bindings':'registration_plan.json exact64parts+Q/raw14/Awhitelist/units/acceptance bindings',
 'limitations':v['limitations'],'next_action':'Wait controller independent acceptance; no automatic A refresh or stage6'}
(P/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'outputs':len(outputs)+1,'database_bytes':manifest['current_database']['bytes'],'A_complete_rows':manifest['A_complete_rows'],'background_processes':processes},ensure_ascii=False))
