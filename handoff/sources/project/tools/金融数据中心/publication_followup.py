"""Follow differing registration and receipt dates before treating index misses as discrepancies."""
from publication_days import scope,scan,read,sha,M,V,WORK,PLAN,MANUAL,RULE,connect,Path,guard,external_output_lock,check,save_new
from publication_index import REPORT as OLD,MASTER,VTIME,PINS,pin
import argparse
SCRIPT=Path(__file__)
OUT=WORK/'V2.2历史披露日证据'/sha(SCRIPT)[:16]
BIND=OUT/'范围.json'
OLD_HASH='ecebf1121cbe717e3a0bb991d6c9053103d88699b035791061777b5d341de4c0'
def follow(db):
    cfg=scope(db)
    pins=cfg['source']
    pin(pins,SCRIPT,sha(SCRIPT));pin(pins,OLD,OLD_HASH)
    for n,p,t in [('登记',OLD,'leg'),('全部申报时钟',VTIME,'ts')]:
        if p==VTIME:pin(pins,p,PINS[p])
        f=p.parent/(n+'.parquet')
        db.read_parquet(pin(pins,f,read(p)['files'][f.name])).create_view(t)
    pin(pins,MASTER,read(OLD)['source'][str(MASTER)])
    logs=read(MASTER)['days']
    days=db.execute("""select strptime(t.filed,'%Y%m%d')::date::varchar f,count(*) n
       from leg l join ts t using(company,adsh) where l.finding in ('ABSENT_IN_DAY','DIFFERENT_FILING')
       and replace(l.dt,'-','')!=t.filed group by 1 order by n desc,f""").fetchall()
    next_days=[d for d,n in days if logs[d][0]!='ARCHIVED']
    check('2024-03-01' in cfg['queue'] and sum(n for d,n in days)==1866,'原疑点日期')
    cfg['followup']=[list(r) for r in days]
    cfg['queue']=list(dict.fromkeys(['2024-03-01']+next_days+cfg['queue']))
    cfg['policy']=dict(cfg['policy'],判断规则='优先核对首轮未命中而登记和接收不同日的全部登记日期，另查闰日次日索引。保留其他所有原队列日期。')
    return cfg
def run(limit):
    import publication_days as daily
    guard(OUT,4<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db:cfg=follow(db)
    binding=save_new(BIND,cfg)
    print('日期',len(cfg['followup']),len(cfg['queue']),flush=True)
    output=daily.OUT
    try:
        daily.OUT=OUT
        scan(cfg,binding,limit)
    finally:daily.OUT=output
if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch-limit',type=int,default=0)
    with external_output_lock(M/'历史每日索引.lock'):run(parser.parse_args().fetch_limit)
