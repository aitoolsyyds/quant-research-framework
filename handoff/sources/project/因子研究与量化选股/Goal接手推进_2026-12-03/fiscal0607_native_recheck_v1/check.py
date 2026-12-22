"""Read existing production with unchanged comparator and versioned candidate expectations."""
from pathlib import Path
import sys,json,hashlib,os,resource
HERE=Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/fiscal_annual_overlap_v2')
BASE=HERE.parents[1]
PIPE=BASE/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'adapters'))
import check_fiscal as c
import pyarrow as pa
pa.set_cpu_count(2);pa.set_io_thread_count(2)
policy_path=PIPE/'adapters/production_runtime_v1/queue_adoption_bundle_v2.json'
pin,policy=c.config(policy_path,'a1ad8584cdbf74bbc33adfa3599acdb9d92c255933aa95019909594bed9a8e07')
run=PIPE/'adapters/runs/fiscal162.201206.201207'
product_ref,product=c.doc(run/'RESULT_READY.json')
assert product['policy']==pin and product['status']=='PRODUCED_AWAITING_INDEPENDENT_CHECK' and product['effects'] is False
terminal=c.doc(PIPE/'runtime/state/attempts/fiscal162.201206.201207/compute-001/exit.json')[1]
attempt=c.doc(run/'attempt.json')[1]
assert terminal['native_exit']==0 and terminal['reason'] is None and terminal['pid']==attempt['pid']
failed=c.doc(PIPE/'runtime/state/attempts/fiscal162.201206.201207/check-001/exit.json')[1]
assert failed['native_exit']==1
candidate=HERE/'expected_candidate/READY.json'
raw=candidate.read_bytes();new=json.loads(raw)
assert new['status']=='INDEPENDENT_ORACLE_ANNUAL_KEEP_LATEST_CANDIDATE' and new['former_rows_reproduced']==2016 and new['producer_result_opens']==0
expected=HERE/'comparison_ready.json'
assert json.loads(expected.read_bytes()) == dict(months=new['monthly_rows'],source_candidate={'path':str(candidate),'bytes':len(raw),'sha256':hashlib.sha256(raw).hexdigest()},scope='ISOLATED_RECHECK_ONLY_NOT_FORMAL_TASK_ACCEPTANCE',effects=False)
ref=c.doc(expected)[0]
periods=['201206','201207']
*_,frozen=c.fiscal_context(policy,periods)
kernel=c.comparator(policy)
results=[]
for period in periods:
 commits=product['commits'][period]
 assert not commits['pending'] and not commits['uncommitted']
 result=c.compare_month(kernel,period,run/f'period={period}',frozen['calculation_plan']['months'][period],ref,{int(b):v for b,v in commits['commits'].items()})
 results.append(result)
 print(json.dumps(result,ensure_ascii=False),flush=True)
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
assert rss<=2*(1<<30),'independent comparison original RSS limit'
report=dict(status='ISOLATED_RECHECK_PASSED_NOT_FORMAL_LEDGER_ACCEPTANCE',pid=os.getpid(),periods=periods,results=results,peak_rss_bytes=rss,original_failed_check_preserved=True,original_comparator=policy['adapter_controls']['fiscal_comparator'],expectation=ref,production=product_ref,effects=False,limitations=['All structural keys, prespecified numerical samples only','No final full-scope annual-overlap impact audit','No scheduler or official ledger state changed'])
c.publish(Path('/Users/LOCAL_USER/Documents/项目/量化研究/因子研究与量化选股/Goal接手推进_2026-12-03/fiscal0607_native_recheck_v1/comparison_result.json'),report)
