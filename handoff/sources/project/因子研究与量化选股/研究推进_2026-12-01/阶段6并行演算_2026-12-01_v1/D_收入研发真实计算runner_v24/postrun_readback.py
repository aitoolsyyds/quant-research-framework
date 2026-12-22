"""Output consistency/readback only. Not an independent raw financial math oracle."""
import collections,hashlib,json,sys
from decimal import Decimal as D,localcontext,ROUND_HALF_EVEN
from pathlib import Path
P=Path(__file__).resolve().parent;C=json.loads((P/'run_contract.json').read_text());O=P/'runs'/C['run_id'];result=json.loads((O/'result.json').read_text());assert result['status']=='COMPLETE_TWO_NATIVE_COHORT_CASES_WAIT_INDEPENDENT_MATH_ACCEPTANCE'
raw=json.loads((O/'raw_values.json').read_text());ev=json.loads((O/'target_evidence.json').read_text());assert len(raw)==len(ev)==2*result['target_members']
assert len({(r['source_id'],r['security_id'],r['period_id'])for r in raw})==len(raw)
for r in raw:
 assert r['period_id']=='202012'and r['signal_available_at']==C['decision_at']and r['equivalence_claim']=='NATIVE_PROJECT_VARIANT'
 assert(r['raw_value']is not None)==(r['value_status']=='FINITE')
 if r['raw_value']is not None:assert D(r['raw_value']).is_finite()
for r in json.loads((P/'code_manifest.json').read_text())['files']:assert hashlib.sha256(Path(r['path']).read_bytes()).hexdigest()==r['sha256']
parts=sorted((O/'cohorts').glob('*.json'));assert len(parts)==17
rdsummary=[];ranksummary=[]
for f in parts:
 a=json.loads(f.read_text());assert len(set(a['complete_pool']))==len(a['complete_pool'])
 assert {x['security_id']for x in a['rows']}<=set(a['complete_pool'])
 if f.name.startswith('RD_'):
  for r in a['rows']:
   if r['value']is not None:
    assert r['bin']==3 and all(not g['state'].startswith('HELD')for g in r['gammas'])
    with localcontext()as c:
     c.prec=80;c.rounding=ROUND_HALF_EVEN;v=[D(g['slope'])for g in r['gammas']if g['slope']is not None];assert v and sum(v)/len(v)==D(r['value'])
  rdsummary.append({'cohort':a['period_id'],'pool':len(a['complete_pool']),'newannualrows':len(a['rows']),'positiveRDI_qcutmembers':sum(x['ratio']is not None for x in a['rows']),'counts':a['counts']})
 else:
  finite=[x['rank']for x in a['rows']if x['rank']is not None];assert sorted(finite)==list(range(1,len(finite)+1));assert len(a['rows'])==len(a['complete_pool']);ranksummary.append({'cohort':a['period_id'],'pool':len(a['complete_pool']),'ranked':len(finite),'counts':a['counts']})
inputs=json.loads((O/'input_preparation.json').read_text());assert len(inputs['payload_reads'])==356 and all(x['diskopens']==1 for x in inputs['payload_reads'].values())and inputs['payload_bytes']==19739947
out={'status':'PASS_READBACK_CONSISTENCY_WAIT_INDEPENDENT_RAW_MATH','feature_rows':len(raw),'source_counts':result['counts'],'rank_cohort_summary':ranksummary,'RD_cohort_summary':rdsummary,'code_input_contract_sha_unchanged':True,'source_original_reads':0,'cache_payload_files_single_open':356,'declared_independence':'selfconsistency only; C/root must independently reconstruct input selection and rawmath','coverage_increment':0}
(O/'readback_checks.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n');print(json.dumps({'status':out['status'],'rows':len(raw),'counts':out['source_counts']},ensure_ascii=False))
