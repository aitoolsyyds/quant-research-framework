"""Reviewed expected supervisor main; exact2025 owner/task/source binding only."""
from pathlib import Path
from types import FunctionType
import importlib.util,json,sys
H=Path(__file__).resolve().parent;G=H.parent;TASK='cross26.2025.bucket00.expected'
s=importlib.util.spec_from_file_location('_frozen2024_expected_supervisor',G/'cross26_2024_expected_execution_v1/run.py');old=importlib.util.module_from_spec(s);s.loader.exec_module(old)
pin=old.pin;SOURCE=old.SOURCE

def phase_source():
 code=old.phase_source();needle='cross26_ns2_input_candidate_v1/scopes/2024/bucket_00/build_expected.py';assert code.count(needle)==1;return code.replace(needle,'cross26_ns2_input_candidate_v1/scopes/2025/bucket_00/build_expected.py')
def preflight():
 for r in json.loads((H/'RELEASE.json').read_bytes())['pins']:assert pin(r['path'])==r,'PIN_DRIFT:'+r['path']
 import recover
 admission=recover.input_admission();a,m=recover.sources();r,b=a.context(recover.OWN);sample=json.loads((recover.OWN/'PRESPECIFIED_SAMPLES.json').read_bytes());assert sample['sample_count']==len(sample['samples']) and r['scope']['year']=='2025' and r['scope']['bucket']==0 and b['shape']==[2927,501,5]
 assert not any((recover.OWN/n).exists()for n in ['EXPECTED_CANDIDATE.json','GOLD_READY.json','production_output']) and not(H/'native').exists(),'FRESH_EXPECTED_NO_RETRY'
 text=(recover.OWN/'build_expected.py').read_text();assert all(x in text for x in ['CALENDAR_ONLY_ORACLE_ACCESS_FORBIDDEN','CALENDAR_ONLY_ORACLE_REFERENCE_FORBIDDEN','FINITE_CASE_REQUIRES_EXACT_LITERAL_AND_RAW_FIELD_INDEPENDENT_READBACK_BEFORE_ADOPTION']);compile(phase_source(),str(SOURCE)+':2025_expected_oneGiB','exec')
 return dict(status='2025_EXPECTED_PROMOTION_STATIC_READY_NOT_ORACLE_PASS',samples=sample['sample_count'],full_keys=sample['full_output_keys'],input_admission=admission['status'],rss_bytes=1<<30,threads=2,oracle_calls=0,factor_calls=0,formal_credit=0)
main=FunctionType(old.main.__code__,vars(old)|dict(H=H,TASK=TASK,preflight=preflight,phase_source=phase_source),old.main.__name__,old.main.__defaults__,old.main.__closure__)
if __name__=='__main__':main()
