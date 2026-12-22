from pathlib import Path
import json,sys,hashlib,os,resource
HERE=Path(__file__).resolve().parent;PIPE=HERE.parents[1]/'本地自动流水线_2026-12-03'
sys.path.insert(0,str(PIPE/'adapters'));import check_fiscal as c
sys.path.insert(0,str(PIPE/'adapters/author_rule_v2'));import versioned
plan=json.loads((HERE/'RECOVERY_PLAN.json').read_bytes());ref=plan['policy'];_,policy=c.config(Path(ref['path']),ref['sha256']);task='fiscal162.201204.201205';period='201204';record=plan['tasks'][task];ready=record['versioned_expectations'][period]
kernel=c.comparator(policy)
result=c.compare_month(kernel,period,PIPE/'adapters/runs'/task/('period='+period),record['calculation_plan']['months'][period],ready,{int(k):v for k,v in record['retained'][period].items()})
rss=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss;assert rss<=2*(1<<30)
(HERE/'COMPLETE_201204_RECHECK.json').write_text(json.dumps(dict(status='ISOLATED_COMPLETE_MONTH_CHECK_PASSED_NOT_OFFICIAL_PAIR_ACCEPTANCE',pid=os.getpid(),peak_rss_bytes=rss,result=result,expectation=ready,source_attempt=record['source_attempt'],original_failure_not_overwritten=True,effects=False),ensure_ascii=False,indent=2));print(json.dumps(result,ensure_ascii=False),flush=True)
