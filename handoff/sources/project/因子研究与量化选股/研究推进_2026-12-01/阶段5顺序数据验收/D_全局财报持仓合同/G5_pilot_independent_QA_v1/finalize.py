"""Finalize from existing QA evidence only; never reopen raw source parquet."""
import json,csv,hashlib,sys,subprocess,os
from collections import Counter
from datetime import datetime,timezone
from pathlib import Path
sys.dont_write_bytecode=True
P=Path(__file__).resolve().parent
DOMAIN=P.parent
STAGE=DOMAIN.parent
ROOT=STAGE/'全局公共清洗有界扩展_v2/production'
def binding(f):
    f=Path(f).resolve();return {'path':str(f),'bytes':f.stat().st_size,'sha256':hashlib.sha256(f.read_bytes()).hexdigest()}
qa=json.loads((P/'qa_result.json').read_text());assert qa['status']=='PASS_FIRST_RG_INDEPENDENT_VALUE_QA_ONLY'
before=json.loads((P/'before_bindings.json').read_text());after=json.loads((P/'after_bindings.json').read_text());assert before==after
# Small/committed artifacts only. Original multi-GB parquet is deliberately not opened.
for b in after:
    current=binding(b['path']);assert all(current[k]==b[k]for k in ['path','bytes','sha256'])
    assert Path(b['path']).stat().st_mtime_ns==b['mtime_ns']
previous=json.loads((DOMAIN/'manifest.json').read_text())
for b in previous['outputs']:assert binding(b['path'])==b
G6=DOMAIN/'G6_config_v1'
if (G6/'manifest.json').exists():
    g6=json.loads((G6/'manifest.json').read_text())
    for b in g6['outputs']:assert binding(b['path'])==b
spec=json.loads((ROOT/'spec.json').read_text())
rows=[]
for f in spec['fields']:
    counts=qa['field_quality'][f['name']]
    rows.append({'field':f['name'],'kind':f['kind'],'source_unit':f['source_unit'],'normalized_unit':f['normalized_unit'],'currency_basis':f['currency_basis'],'scale_power10':f['scale_power10'],'cells_compared':sum(counts.get(k,0)for k in ['VALID','SOURCE_NULL','EMPTY_STRING','NOT_APPLICABLE','INVALID_NUMERIC','NONFINITE','PRECISION_LOSS','INVALID_DATE','INVALID_BOOLEAN','INVALID_NATIVE_ID','UNKNOWN_CODE_PRESERVED','RANGE_OVERFLOW','UNIT_ROLE_UNRESOLVED']),'valid':counts.get('VALID',0),'source_null':counts.get('SOURCE_NULL',0),'empty_string':counts.get('EMPTY_STRING',0),'numeric_valid':counts.get('valid_numeric',0),'zero':counts.get('zero',0),'negative':counts.get('negative',0)})
with (P/'field_comparison_summary.csv').open('w',newline='')as f:
    w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
marker=json.loads((P/'SOURCE_READ_STARTED.json').read_text())
ps=subprocess.run(['ps','-p',str(marker['pid']),'-o','pid=,command='],capture_output=True,text=True)
assert ps.returncode==1 and not ps.stdout.strip()
active=[]
for line in subprocess.check_output(['ps','-axo','pid=,ppid=,comm=,args=']).decode('utf-8',errors='replace').splitlines():
    a=line.split(None,3)
    if len(a)==4 and 'python'in Path(a[2]).name.lower()and str(P)in a[3]and int(a[0])!=os.getpid():active.append(line.strip())
assert not active
issues=[{'id':'G5-QA-SCOPE','status':'LIMITED_PASS_RG0_ONLY','fact':'13,762,560fieldvaluecells compare exactly; other26RG/3,117,562rows not read','action':'Do not extend to full fundamentals or complete stage5'},
{'id':'G5-QA-TIME','status':'WAIT_PURPOSE_EVIDENCE','fact':'public_date is AR source filingday only; all actual/assumed time virtualNULL; MR notbackfill','action':'No as-published/historicalpurpose certification from storageQA'},
{'id':'G5-QA-NATIVE','status':'NOT_INDEPENDENTLY_REDERIVED','fact':'NativeNULL/rowmask/state consistency checked; native bridge correctness not separately rebuilt','action':'Keep existing approved mapping scope; no issuerME/per-share expansion'},
{'id':'G5-QA-RESUME','status':'READONLY_BRANCH_AND_CHECKPOINT_VERIFIED','fact':'7receiptlists and0..122879continuous; authorizedcomplete andnextoffset122880 verified; append_scope not invoked','action':'Do not claim new actualwriterresume run; A already owns writer'},
{'id':'G5-QA-EXCEPTION-COVERAGE','status':'NOT_OBSERVED_IN_REAL_RG0','fact':'Real source parse reasons onlyVALID andEMPTY_STRING; invalidnonfiniteoverflow synthetic oracle checked, not evidence of raw suchcases','action':'Retain future-field anomaly checks; no universal absence claim'}]
(P/'issues.json').write_text(json.dumps(issues,ensure_ascii=False,indent=2)+'\n')
input_paths=[P/'before_bindings.json',P/'after_bindings.json',ROOT/'spec.json',ROOT/'state.json',DOMAIN/'field_contracts_176.json',STAGE/'全局公共清洗有界扩展_v2/bounded_store.py',STAGE/'全局公共清洗有界扩展_v2/bounded_kernel.py',STAGE/'全局公共清洗有界扩展_v2/key_qc.py',STAGE/'全局公共清洗有界扩展_v2/source.py',STAGE/'全局公共清洗有界扩展_v2/legacy.py',STAGE.parents[1]/'研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv']
now=datetime.now(timezone.utc).isoformat()
record={'version':'D.fundamentals-firstRG-independent-QA.1','recorded_at_utc':now,'authorization':'Controller new bounded stage5,sourcefundamentalsRG0one readonlystream;noother26RG/noAwrite/nofactor','controller_thread':'REF_REDACTED','commands':[{'argv':[sys.executable,'-B',str(P/'independent_qa.py'),'--test-only'],'exit':0,'oracle_fixture_checks':19},{'argv':[sys.executable,'-B',str(P/'independent_qa.py'),'--run'],'session_id':62807,'actual_PID':marker['pid'],'exit':0,'stdout_stderr':'run.log'}],'actual_result':{'source_value_cells':13762560,'numeric_field_positions':12902400,'quality_state_cells':27525120,'valid_numeric_values':sum(x['numeric_valid']for x in rows),'source_empty_string_cells':sum(x['empty_string']for x in rows),'mismatches':0,'binding_entries':47,'drift':False,'source_stream_calls':1,'source_RG':[0],'replay_forbidden_marker':'SOURCE_READ_STARTED.json'},'previous_artifacts':{'old_D_domain_files_unchanged':len(previous['outputs']),'G6_config_outputs_unchanged':len(g6['outputs']) if (G6/'manifest.json').exists()else None},'background':{'claim':'已核实无本任务活跃后台进程','actual_PID_check':{'PID':marker['pid'],'ps_exit':ps.returncode,'stdout':ps.stdout},'method':'live ps exact PID then exacttaskpath Python argv; unifiedexec session returnedexit0','active':active},'acceptance':'PASS_EXECUTOR_RG0_NUMERIC_SCOPE_PENDING_CONTROLLER','limitations':qa['limitations'],'next':'Wait controller; do not rerun or delete source-read marker; no newstage'}
(P/'execution_record.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
manifest={'version':'D.fundamentals-firstRG-independent-QA.1','status':'DELIVERED_PENDING_CONTROLLER','result':qa['status'],'created_at_utc':now,'input_metadata_code_bindings':[binding(f)for f in input_paths],'A_committed_before_after_bindings':'47entries in before_bindings.json and after_bindings.json; same hashes','source_binding_without_GB_rehash':{k:spec[k]for k in ['source_path','source_file_id','source_bytes','source_mtime_ns','source_rows','source_row_groups']},'rows_compared':122880,'fields':112,'numeric_fields':105,'source_value_cells':13762560,'quality_state_cells':27525120,'scope':'OnlysourceRG0/currentfieldspec;not financial historicalusePASS','outputs':[binding(f)for f in sorted(P.iterdir())if f.is_file()and f.name!='manifest.json'],'self_hash_excluded':True}
(P/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':manifest['status'],'source_value_cells':13762560,'numeric_valid':record['actual_result']['valid_numeric_values'],'outputs':len(manifest['outputs'])+1,'source_PID_absent':True},ensure_ascii=False))
