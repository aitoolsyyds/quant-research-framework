"""Check the conflicting EDGAR instants against individual public submission headers."""
from datetime import datetime,timezone
from pathlib import Path
import re,sys,time
from urllib.error import HTTPError
from zoneinfo import ZoneInfo
from center import V,M,guard,check,sha,read,now,external_output_lock
from governance import WORK,PLAN,RULE
from first_price_filings import REPORT
from first_price_filings_check import PROOF,POLICY as BASE
from fiscal_headers import location,fetch,validate
from evidence import save_new

SCRIPT=Path(__file__)
OUT=WORK/'首日申报时差原件'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='对申报窗口内全部接收时刻差异核原始提交头。不同字符串、时区假设和确凿证据单独记录。',
    范围='两包逐项相比仅有接收时间差异的四份。逐项保留头部、原值、转换与未决信息。',
    判断规则='逐份匹配 CIK、申报号、申报日、类别和接收秒。从原始纽约当地时间反向换算 UTC 并同逐份正向转换比对。不据此推定公开或供应商到达。',
    失败恢复='默认仅回读。声明 --fetch 后逐件执行，失败保留异常，不盲重试。')
def run(online):
    guard(OUT,3<<30)
    doc=read(PROOF)
    check(sha(PROOF)=='bb7e334d54bdc2b04c580884aa2a3772fc1aa30314ffa6a32e01eaf6e6d06406'
        and sha(REPORT)==doc['source'] and doc['plan']==sha(PLAN),'关联')
    tasks=read(REPORT)['tasks']
    OUT.mkdir(exist_ok=True,parents=True)
    out={}
    binding=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),helper=sha(SCRIPT.with_name('fiscal_headers.py')),
        version=RULE,snapshot=V,plan=sha(PLAN),policy=POLICY,source=sha(PROOF)))
    for k,diff in doc['changes'].items():
        t=tasks[k]
        check(set(diff)=={'acceptanceDateTime'} and diff['acceptanceDateTime'][1]==t['acceptanceDateTime'],'时差类型')
        a,b=diff['acceptanceDateTime']
        job=dict(cik=t['cik'],acc=t['accessionNumber'],form_old=t['form'],form_new=t['form'],
            filed_old=t['filingDate'],filed_new=t['filingDate'],old=a,new=b)
        f,p,url=location(job)
        if not f.exists():
            if not online or list(OUT.glob(k+'-failed*')):continue
            try:
                fetch(job)
            except Exception as e:
                status=getattr(e,'code',None)
                retry=e.headers.get('Retry-After') if isinstance(e,HTTPError) else None
                save_new(OUT/(k+'-failed-'+str(time.time_ns())+'.json'),dict(key=k,error=type(e).__name__,
                    at=now(),binding=binding,status=status,retry=retry))
                if status not in (502,503,504) or retry:raise
                continue
        result=validate(job)
        stamp=None
        if result['status'] in ('OLD_NY','NEW_NY'):
            found=[v.split('>',1)[1].strip() for v in f.read_text(errors='replace').splitlines()
                   if v.upper().startswith('<ACCEPTANCE-DATETIME>')]
            check(found==result['acceptance'] and len(found)==1,'独立原行')
            local=datetime.strptime(found[0],'%Y%m%d%H%M%S').replace(tzinfo=ZoneInfo('America/New_York'))
            stamp=local.astimezone(timezone.utc)
            check([datetime.fromisoformat(v)==stamp for v in (a,b)]==
                [result['status']=='OLD_NY',result['status']=='NEW_NY'],'时刻互证')
        out[k]=dict(job=job,verification=result,source=str(f),url=url,
                    if_new_york=stamp.isoformat() if stamp else None,availability=None)
        print(k,result['status'],result['acceptance'],flush=True)
    if len(out)==len(doc['changes']):
        f=OUT/'接收时差.json'
        print(f,save_new(f,dict(binding=binding,entries=out,eligible=False,corrected=0)))
    else:
        print('需原件',sorted(set(doc['changes'])-out.keys()))

if __name__=='__main__':
    check(sys.argv[1:] in [[],['--fetch']],'参数')
    with external_output_lock(M/'机构持仓取证.lock'):
        run(bool(sys.argv[1:]))
