"""Recent disclosure-day scope, independent of observed financial values and return labels."""
import argparse
from pathlib import Path
from center import check,guard,sha,M,read,external_output_lock
from trial_v32 import task_check,bind,TARGET
from normalize import connect
from asof_evidence import CLOCK,load_events
from research_delivery import REPORT
from research_gp_replay import CAL
from evidence import save_new
import daily_indexes as feed
import publication_days as daily
FILE=Path(__file__).resolve()
ROOT=TARGET.parent/'V3.2收件核验'/sha(FILE)[:16]
PLAN=ROOT/'收件核验范围.json'
def scope(db):
    task_check()
    pins={}
    for f,h in [(REPORT,'efd88b4e3bd883304bcb870aad0abe4b5a6e0540c0034a214a876e20ce906708'),
          (CLOCK/'全量时序.json','04e690e131727c70827fb62fb7fd36d1100b7fed836f92e19f03ee36d6b49e39'),
          (CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')]:
        bind(f,h,pins)
    load_events(db)
    q=db.execute
    q("""create temp table req as select cik,accession adsh,form,filed,report_raw period_day,received_from,
       repeats,subjects,clock_conflict,period_after_filed from filing_events
       where family='FISCAL' and form in ('10-K','10-Q') and filed between '2026-11-01' and '2026-12-11'""")
    days=q("select filed,count(*) from req group by 1 order by 1").fetchall()
    check(len(days)==28 and sum(n for _,n in days)==4531,'events')
    return dict(program=sha(FILE),worker=sha(daily.SCRIPT),fetch=sha(feed.SCRIPT),pins=pins,
        queue=[d for d,n in days],stats={d:[n] for d,n in days},
        scope='11月整月至12月归档覆盖末日，SEC全索引范围10-K/10-Q逐笔。供应商ARY对10-K，ARQ对10-Q，两期主档按CIK和永久号对齐。同日清单仅作日期证据。另列Nasdaq普通股分类线索，不认证资格。',
        method='按全部原始申报登记和两批实际内容的并集保留缺口。相同哈希回执只算一个版本。直接科目毛利、资产分别核是否存在与修订。按公开日后2、5、10个完整交易日，仅统计已实收且可定位的上界。超期才收到文件不认定供应商迟到。不得外推到历史。',returns_read=False,formal=False)
def run(n):
    guard(ROOT,3<<30)
    ROOT.mkdir(parents=True,exist_ok=True)
    with connect() as db:cfg=scope(db)
    h=save_new(PLAN,cfg)
    print(h,flush=True)
    previous=daily.OUT
    try:
        daily.OUT=ROOT
        daily.scan(cfg,h,n)
    finally:daily.OUT=previous
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史每日索引.lock'):run(ap.parse_args().fetch_limit)

