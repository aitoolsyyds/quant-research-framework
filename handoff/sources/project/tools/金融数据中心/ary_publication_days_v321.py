"""Freeze the annual filing-day census before reading SEC daily indexes. No outcomes."""
from pathlib import Path
import argparse
from center import read,sha,check,M,guard,external_output_lock
from normalize import connect
from trial_v32 import task_check,bind
from evidence import save_new
from verify_direct_ary_v321 import ROOT0,RANKS,AUDIT0
import publication_days as daily
from daily_indexes import SCRIPT as FETCHER
FILE=Path(__file__).resolve()
ROOT=ROOT0/('公开日期-'+sha(FILE)[:12])
PLAN=ROOT/'日期顺序.json'
def attach(db):
    task_check()
    pins={}
    bind(RANKS,'8b998184de5775a54d41b874bc3bae331b44df89e137b41bc44c19ebf8767cdd',pins)
    bind(AUDIT0,'b7d7e77982461c921490ecb625e1897f342bbea83bed47831f144ff8b3530477',pins)
    check(not read(RANKS)['returns_read'] and not read(AUDIT0)['formal'],'isolation')
    n='月末全榜.parquet'
    db.read_parquet(bind(ROOT0/n,read(RANKS)['files'][n],pins)).create_view('board')
    db.execute("set timezone='America/New_York'")
    return pins
def plan(db):
    pins=attach(db)
    q=db.execute
    totals=q("""select file_day,count(*),countif(eq_rank<=20),countif(g_rank<=20),countif(cg_rank<=20),
         countif(cm_rank<=20),count(distinct accession),countif(not post_update),
         count(*) filter(eq_rank<=20 and coalesce(old_eq,21)>20)
         from board where g_rank is not null group by 1""").fetchall()
    stats={x[0]:[i or 0 for i in x[1:]] for x in sorted(totals)}
    check(len(stats)==1890 and sum(v[0] for v in stats.values())==89716 and sum(v[5] for v in stats.values())==9114,'dates')
    queue=sorted(stats,key=lambda d:(-int(bool(sum(stats[d][1:5]))),-stats[d][1],-sum(stats[d][1:5]),-stats[d][0],d))
    return dict(program=sha(FILE),worker=sha(daily.SCRIPT),fetcher=sha(FETCHER),pins=pins,stats=stats,queue=queue,
            columns=['uses','eq20','g20','cg20','cm20','filings','not_later_update','changed_eq20'],
            scope='全部年报评分所用申报日，优先影响同池等权和其他前20的原件。官方日清单仅为披露日证据，不代替发布秒数、供应商送达或历史资格。',formal=False,returns_read=False)
def main(limit):
    guard(ROOT,4<<30)
    ROOT.mkdir(exist_ok=True)
    with connect() as db:cfg=plan(db)
    check(limit>=0,'limit')
    h=save_new(PLAN,cfg)
    print('queue',h,len(cfg['queue']),flush=True)
    original=daily.OUT
    try:
        daily.OUT=ROOT
        daily.scan(cfg,h,limit)
    finally:daily.OUT=original
if __name__=='__main__':
    ap=argparse.ArgumentParser()
    ap.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史每日索引.lock'):main(ap.parse_args().fetch_limit)
