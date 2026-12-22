"""Finalize immutable technical handoff; hash only small code/metadata/output files."""
import json,hashlib,sys,subprocess,os
from pathlib import Path
from datetime import datetime,timezone
sys.dont_write_bytecode=True
from generate_config import P,DOMAIN,COMMON,binding

def check_bind(record):
    current=binding(record['path'])
    if current!=record:
        raise ValueError('INPUT_OR_FROZEN_BINDING_CHANGED: '+record['path'])

inputs=json.loads((P/'input_bindings.json').read_text())
for b in inputs['files']:
    check_bind(b)
old=json.loads((DOMAIN/'manifest.json').read_text())
for b in old['outputs']:
    check_bind(b)
results=json.loads((P/'fixture_results.json').read_text())
assert all(c['pass']for c in results['checks']) and results['check_count']==175
assert results['kernel_binding']==binding(COMMON/'kernel.py')
issues=[
 {'id':'G6-HOLD-TIME','status':'WAIT_HISTORICAL_USES_ONLY','scope':'all3tables/original3uses','fact':'actual publication/amendment/vintage unavailable; actual and assumed time NULL','action':'keep snapshot facts, do not set quarterend+45 or silently release3uses'},
 {'id':'G6-HOLD-COUNT','status':'PARTIAL_DOMAIN_IMPLEMENTATION','scope':'16countfields','fact':'Existing convert has no dedicated integer-count kind; Decimal storage tested, integer/nonnegative/int64 semantics not enforced','action':'A adopt explicit count QA/type policy before count-purpose claims; do not use native_id conversion or silently coerce fractions'},
 {'id':'G6-HOLD-ENTITY','status':'WAIT_A_COMMON_ADOPTION','scope':'3tables','fact':'schema declares investor/position/underlying-summary entities, existing clean_batch lacks matching branches','action':'A sole writer implements/adopts rules, verifies native=NULL or supported exact identity; no investor-as-security'},
 {'id':'G6-HOLD-BUSINESS','status':'DECLARED_NOT_ENFORCED','scope':'quarterend/IDformat/nonnegative/source-resolution/type-specific-use','fact':'kernel.convert covers parsing/exactscale, not these economic/domain checks','action':'retain constraint metadata and source refs; do not advertise all-purpose clean readiness'},
 {'id':'G6-HOLD-REAL-COVERAGE','status':'NOT_SCANNED_THIS_TASK','scope':'all84,882,686sourcefacts','fact':'only footer checked; oldQC remains limited to4holdings_ticker fields','action':'No new full numeric QC claim; production must be separately authorized'},
 {'id':'G6-HOLD-FND','status':'METADATA_CONFLICT_RETAINED','scope':'holdings_investor.fndunits','fact':'cached label/codeFND vs descriptionpreferred; scale1000 unchanged','action':'preserveFND qualifier; no PRF relabel'}]
(P/'issues.json').write_text(json.dumps(issues,ensure_ascii=False,indent=2)+'\n')
active=[]
for line in subprocess.check_output(['ps','-axo','pid=,ppid=,comm=,args=']).decode('utf-8',errors='replace').splitlines():
    a=line.split(None,3)
    if len(a)==4 and 'python' in Path(a[2]).name.lower() and str(P)in a[3] and int(a[0])!=os.getpid():active.append(line.strip())
assert not active
now=datetime.now(timezone.utc).isoformat()
record={'version':'D.holdings-config.1','recorded_at_utc':now,'authorization':'Controller new bounded stage5 holdings64 config; no sourcebody or production; exclusive G6_config_v1','official_state':'controller owned; task technical log only','commands':[{'argv':[sys.executable,'-B',str(P/'generate_config.py')],'exit':0,'stdout':'generate.log'},{'argv':[sys.executable,'-B',str(P/'test_fixtures.py')],'exit':0,'stdout':'test.log'}],'changes':[{'before':'Existing D domain176contract only; A G1 nonholdings schema placeholder','after':'D proposed holdings-only64spec using unchanged A schema shape and kernel.convert','reason':'Controller requested reusable perfield configuration module','adoption':'PENDING_CONTROLLER_AND_A;not written to A'},{'before':'D count normalized intent int64; existingkernel cannot express counting kind','after':'Actual physicaltype explicitlyDecimal;16int64 semantic targets retained as pending','reason':'Preserve zero/negative/fraction sourcefacts without misusing native_security_ID parsing'}],'actual_validation':{'checks':175,'artificial_conversion_groups':68,'footer_files':3,'source_body_reads':0,'source_row_groups_read':0,'input_smallfile_bindings':len(inputs['files']),'old_domain_frozen_outputs_unchanged':len(old['outputs']),'kernel_unchanged_since_generator':True},'background':{'result':'已核实无本任务活跃后台进程','method':'live ps pid/ppid/comm/args, exact taskpathPythonargv; foreground calls completed','active':active},'current_scope':'PASS_CONFIG_AND_FIXTURE_ONLY','uncompleted':'A adoption/entity integration/domainQA/realfullQC/historicalpublication','next':'Wait controller independent acceptance; no stage6/no rawscan/no production'}
(P/'execution_record.json').write_text(json.dumps(record,ensure_ascii=False,indent=2)+'\n')
outputs=[binding(f)for f in sorted(P.iterdir())if f.is_file()and f.name!='manifest.json']
manifest={'version':'D.holdings-config.1','status':'DELIVERED_PENDING_CONTROLLER','scope_status':{'config_and_synthetic_kernel_convert':'PASS','business_domain_enforcement':'PARTIAL_EXPLICIT_PENDING_A','historical_signal_uses':'WAIT_PUBLICATION_REVISION','production_authorization':False},'created_at_utc':now,'tables':{'holdings':6,'holdings_ticker':29,'holdings_investor':29},'fields':64,'storage_types':{'decimal256(76,18)':54,'date32':3,'string':7},'semantic_counts_using_decimal_pending_int64_qa':16,'fixture_checks':175,'artificial_conversion_groups':68,'source_body_reads':0,'source_RG_reads':0,'kernel':binding(COMMON/'kernel.py'),'schema_config':binding(COMMON/'schema_config.py'),'input_bindings':binding(P/'input_bindings.json'),'outputs':outputs,'self_hash_excluded':True,'known_limits':'issues.json; all3holdings historical uses remainWAIT; no sourcevalues generated'}
(P/'manifest.json').write_text(json.dumps(manifest,ensure_ascii=False,indent=2)+'\n')
print(json.dumps({'status':manifest['status'],'output_files':len(outputs)+1,'input_bindings':len(inputs['files']),'old_frozen_outputs_unchanged':len(old['outputs']),'checks':175},ensure_ascii=False))
