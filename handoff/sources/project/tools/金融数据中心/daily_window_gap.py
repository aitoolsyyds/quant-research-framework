"""Look for omitted accessions by exact number, including amended dates and other issuers."""
from collections import Counter
from datetime import date,timedelta
from pathlib import Path
from urllib.error import URLError
import argparse
import time

from center import M,V,read,guard,check,sha,now,external_output_lock
from governance import PLAN,WORK,RULE
from evidence import save_new
from daily_indexes import quarter,path,check_file,download
from daily_windows import shortlist
from daily_index_match import parse,LINE
from daily_window_replay import OUT as PREV,POLICY as PRIOR

SCRIPT=Path(__file__)
OUT=WORK/'回查未命中申报'/sha(SCRIPT)[:16]
POLICY=dict(PRIOR,目标='在较迟接收日未定位的申报不预设主体和表单，按申报号跨日回查。',
    范围='未命中键从登记至变动或接收日的较晚者，再延长七个自然日。头部日期沿用前序核对。超出本次连续窗口不外推。',
    输入='四项日期已核凭证和所涉期间每日索引。',
    判断规则='以申报号在全表定位，并分别检查实际主体、原始表单与日期。仅同主体不算命中。',
    输出='准确原行，所有同主体其他申报及日期缺口，零命中保留。',
    完成条件='逐日回读所有可用文件。未命中仍限制历史使用，不据此推断申报不存在。')
def run(limit):
    guard(OUT,2<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    base=PREV/'日期回读.json'
    report=read(base)
    check(report['program']==sha(SCRIPT.with_name('daily_window_replay.py')) and report['plan']==sha(PLAN),'version')
    main=read(next(Path(p) for p in report['references'] if Path(p).name=='原始时序.json'))
    todo={}
    for acc,info in report['rows'].items():
        if info['first_observed'] is not None:
            continue
        obj=main['cases'][acc]
        dates=obj['dates']
        start=date.fromisoformat(dates['filed'])
        last=date.fromisoformat(max(dates['accepted'],dates['changed'] or ''))+timedelta(days=7)
        check(0<=(last-start).days<90,'different range')
        todo[acc]=dict(cik=obj['cik'],form=obj['form'],days=[(start+timedelta(days=i)).isoformat() for i in range((last-start).days+1)])
    rule=save_new(OUT/'范围.json',dict(policy=POLICY,snapshot=V,plan=sha(PLAN),version=RULE,program=sha(SCRIPT),binding=sha(base),jobs=todo))
    calls=0
    refs={}
    stats=Counter()
    outcome={}
    for acc,j in todo.items():
        rows={}
        for day in j['days']:
            catalog=quarter(day)+'/index.json'
            refs[catalog]=check_file(catalog)
            name=shortlist(day,read(path(catalog)))
            if not name:
                rows[day]=dict(status='UNLISTED')
                stats['unlisted']+=1
                continue
            if not path(name).exists():
                check(calls<limit,'insufficient index budget')
                calls+=1
                try:
                    download(name)
                except (URLError,TimeoutError,ConnectionError) as exc:
                    save_new(OUT/('失败-'+str(time.time_ns())+'.json'),dict(rule=rule,file=name,at=now(),
                        code=getattr(exc,'code',None),retry=getattr(exc,'headers',{}).get('Retry-After')))
                    raise
            refs[name]=check_file(name)
            n,subjects=parse(name,day,{j['cik']})
            hits=[]
            raw=path(name).read_bytes()
            for i,line in enumerate(raw.splitlines(),1):
                if acc.encode() in line:
                    m=LINE.fullmatch(line)
                    check(m and m[6].decode()==acc,'accession')
                    hits.append([i,m[1].decode().zfill(10),m[3].decode(),m[4].decode()])
            check(raw.count(acc.encode())==len(hits),'full scan')
            rows[day]=dict(status='READ',source=name,count=n,hits=hits,same_cik=subjects.get(j['cik'],[]))
            stats.update(files=1,matched=len(hits),examined=n)
        outcome[acc]=rows
    print(save_new(OUT/'扩窗复核.json',dict(rule=rule,files=refs,counts=dict(stats),by_key=outcome,eligible=False)),dict(stats),calls)

if __name__=='__main__':
    p=argparse.ArgumentParser()
    p.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史每日索引.lock'):
        run(p.parse_args().fetch_limit)
