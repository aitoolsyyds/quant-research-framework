from pathlib import Path
import json,hashlib
HERE=Path(__file__).resolve().parent;BASE=HERE.parent;PLAN=BASE/'cross26_next_buckets_plan_v1';EXPECTED=BASE/'cross26_remaining_expected_v1'
def pin(p):
 raw=p.read_bytes();return dict(path=str(p),bytes=len(raw),sha256=hashlib.sha256(raw).hexdigest())
def checked(ref):
 p=Path(ref['path']);assert pin(p)==ref;return json.loads(p.read_text())
def main():
 jobs=json.loads((PLAN/'JOBS.json').read_text())['jobs'];assert len(jobs)==62;records=[]
 for job in jobs:
  bucket=job['bucket'];folder=PLAN/f'bucket_{bucket:02d}';e=json.loads((folder/'EXPECTED_CANDIDATE.json').read_text());w=json.loads((folder/'ROOT_ACCEPTANCE.json').read_text());r=checked(job['request']);samples=checked(job['sample_plan']);assert e['scope']==r['scope']==job['scope'] and e['request']==job['request'] and e['sample_plan']==job['sample_plan'] and e['input_capsule']==job['capsule'];assert e['states']=={'HELD':312} and e['sample_count']==312 and e['finite_arithmetic_cases']==0 and not e['production_factor_results_opened'];assert {tuple(x['key']) for x in e['values']}=={tuple(x['key']) for x in samples['samples']};assert w['independent_expectation']==pin(folder/'EXPECTED_CANDIDATE.json') and w['samples']==312 and w['reference_unknowns_preserved']
  owner=PLAN if bucket in [0,35] else EXPECTED;exits={}
  for phase in ['expected','check']:
   p=owner/'native'/f'bucket_{bucket:02d}'/(phase+'.exit.json');exit=json.loads(p.read_text());assert exit['native_exit']==0 and exit['reason'] is None and exit['source']=='OWN_SUBPROCESS_WAIT';exits[phase]=pin(p)
  records.append(dict(bucket=bucket,keys=job['keys'],request=job['request'],capsule=job['capsule'],gold=pin(folder/'EXPECTED_CANDIDATE.json'),independent_witness=pin(folder/'ROOT_ACCEPTANCE.json'),sample_plan=job['sample_plan'],native_exits=exits,shared_market=str(folder/'shared_market')))
 result=dict(status='ROOT_EXACT62_SCOPE_INPUTS_AND_INDEPENDENT_STATE_CASES_ADOPTED_NOT_PRODUCTION_ACCEPTANCE',keys=sum(x['keys'] for x in records),samples=312*len(records),buckets=62,records=records,source_preparation=pin(PLAN/'RELEASE.json'),root_input_readback=pin(EXPECTED/'PREPARATION_READBACK.json'),finite_arithmetic_cases=0,formal_credit=0,decision_origin='Current full-range Goal authorization and actual input/independent native receipts;not human approval receipt',efficacy_authorized=False,effects=False)
 with (HERE/'INPUT_ACCEPTANCE.json').open('x') as f:json.dump(result,f,ensure_ascii=False,indent=2)
 print(json.dumps({k:v for k,v in result.items() if k not in ['records','source_preparation','root_input_readback']},ensure_ascii=False))
if __name__=='__main__':main()
