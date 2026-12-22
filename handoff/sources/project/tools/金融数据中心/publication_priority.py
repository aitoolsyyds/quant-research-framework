"""Freeze a joint query schedule. Dates are download priorities, never model inputs."""
import argparse
from collections import defaultdict
import publication_days as daily
import daily_indexes
from publication_replay import (FINAL,DIGEST,REPORT,bind,WORK,M,MANUAL,PLAN,RULE,V,connect,Path,guard,check,read,
    sha,pin,save_new,external_output_lock,POLICY as BASE)
from publication_lookup import PROOF
SCRIPT=Path(__file__)
OUT=WORK/'V2.2共用日期任务'/sha(SCRIPT)[:16]
BIND=OUT/'日期任务.json'
POLICY=dict(BASE,目标='按日合并原财报、市场登记、受理的真实范围，避免从仅按财报生成的日期队列漏取登记。',
 输入='上轮172日回放及已核验的市场和财报原键，保留全部日期与无引用状态。',
 判断规则='同日同证券同参照去重，按实际研究观察未知位置降序，再以直接财报引用及全部引用排序。独立保留池外数、登记日和受理日。只影响取证顺序。已取得原件复用。',
 输出='冻结日期清单及归档摘要，未列目录、未取目录、未取文件和已归档分别保留。',
 独立验收='按观察逐键反查聚合清单，复查新增日期、晚到冲突、原始归档行号、未变输入、重复运行和断点续接。',
 完成条件='所有日期对账并登记实际状态。只对已取得日期判定索引证据。未取、未见及未证明可用均不得放行。')
def scope(db):
    pins=bind(db)
    pin(pins,REPORT,PROOF)
    for p in (SCRIPT,daily.SCRIPT,daily_indexes.SCRIPT,Path(__file__).with_name('publication_replay.py')):
        pin(pins,p,sha(p))
    old=read(Path(read(FINAL)['log']))['days']
    q=db.execute
    # Dual-role issuers and multiple statements can refer to the same market key.
    q("""create temp table counts0 as select id,ref,countif(not outside0) uses0,countif(outside0) unknown0,
        countif(monthly and not outside0) monthly0 from a0 where ref is not null group by id,ref""")
    q("""create temp table by_day as select id,ref,strptime(filed,'%Y%m%d')::date::varchar d,
         bool_or(finding='NOT_SEEN') unseen from l group by all""")
    zero=lambda:[0]*8
    dates=defaultdict(zero)
    for d,n,v in q("""select filed,count(*),countif(amount_state='DIRECT_AMOUNTS')
            from f where adsh is not null group by 1""").fetchall():
        dates[d][:2]=n,v
    check(set(dates)==set(old),'财报日期')
    for d,k,n,missing,outside,months in q("""select d,count(*),coalesce(sum(uses0),0),
         coalesce(sum(uses0) filter(unseen),0),coalesce(sum(unknown0),0),coalesce(sum(monthly0),0)
         from by_day left join counts0 using(id,ref) group by 1""").fetchall():
        dates[d][2:7]=k,n,missing,outside,months
    for d,k in q('select dt,count(*) from l group by 1').fetchall():dates[d][7]=k
    check(len(dates)==2935 and len(old)==2852 and sum(r[0] for r in dates.values())==576553 and
          sum(r[7] for r in dates.values())==455916,'总量')
    queue=sorted(dates,key=lambda d:(-dates[d][4],-dates[d][1],-dates[d][0],-dates[d][5],d))
    return dict(snapshot=V,version=RULE,manual=sha(MANUAL),plan=sha(PLAN),source=pins,policy=POLICY,
        fields=['fiscal_uses','direct_amount_uses','distinct_ref','observations','unseen','outside','monthly','receipt_legs'],
        stats=dict(sorted(dates.items())),queue=queue,added=sorted(set(queue)-set(old)),eligible=False,applied=False)
def run(limit):
    check(limit>=0,'请求数')
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:cfg=scope(db)
    digest=save_new(BIND,cfg)
    print('范围',digest,len(cfg['queue']),len(cfg['added']),cfg['queue'][:4],flush=True)
    previous=daily.OUT
    try:
        daily.OUT=OUT
        daily.scan(cfg,digest,limit)
    finally:daily.OUT=previous
if __name__=='__main__':
    cli=argparse.ArgumentParser()
    cli.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史每日索引.lock'):run(cli.parse_args().fetch_limit)
