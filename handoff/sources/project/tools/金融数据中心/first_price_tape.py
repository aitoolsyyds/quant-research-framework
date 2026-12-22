"""Freeze the full first-price cohort. Reuse public daily report files by date, never by ticker."""
from argparse import ArgumentParser
from collections import Counter
from pathlib import Path
from center import M, V, guard, read, check, sha, external_output_lock
from governance import PLAN, WORK, RULE
from normalize import connect
from event_history import tape
from event_tape import ROOT, POLICY as BASE
from key_clock_price_check import OUT as QUOTES, PRICES
from evidence import save_new

SCRIPT=Path(__file__)
OUT=WORK/'首价边界监管取证'/sha(SCRIPT)[:16]
FIRST='2018-08-01'
POLICY=dict(BASE,
    目标='在两版共同缺首日前一交易日报价的全体观察中核查是否已有同码报送。另查旧主档退出而在研究期有观察的全部证券。',
    范围='2015 至 2025 逐日观察。两版缺价及次日原件全查。CNMS 自 2018 年 8 月起。TNT 在证书、停牌、撤回前后另查两类市场。',
    输入='已独立复核的日线观察键、两版原件和证券编号，交易日历、FINRA 逐日监管报送。',
    判断规则='先冻结全部观察和日期，再按日期去重。只检索历史与当版候选代码，不将近似代码并入任何证券。空白、文件未取、来源日期不支持和有报送分开。',
    输出='首价观察及次日队列，分日原件和逐行报送索引。先取得缺主档窗口，再取共同缺口观察日及次日对照。',
    修复边界='仅核有无报送。任何价格、身份、资格或真实可用时刻不得从成交子集补齐。历史日线不能以次日首价代填。',
    独立验收='从原件和历史日历逐日反查事件日、数量、证券主档、板块及同名代码。未取得独立证据不批准用途。',
    失败恢复='受保护入口串行取件。锁内写入并按逐日摘要续跑。失败保留原始原因，不无条件重试。')

def scope():
    file=QUOTES/'原件对照.json'
    prior=read(file)
    cfg=read(QUOTES/'范围.json')
    check(sha(file)=='74b94c38eafb558a4d8004554db3bcc6fc530b8b9cfea2a8cece53ecdab96b24'
          and prior['binding']==sha(QUOTES/'范围.json') and cfg['prior']==sha(PRICES/'范围.json')
          and cfg['plan']==sha(PLAN) and cfg['version']==RULE,'行情链')
    files=[]
    for year,h in prior['parts'].items():
        audit=QUOTES/year/'年度.json'
        f=audit.parent/'重点位置.parquet'
        check(sha(audit)==h and sha(f)==read(audit)['stats']['positions'],'年度')
        files.append(str(f))
    with connect() as db:
        db.read_parquet(files,hive_partitioning=False).create_view('events')
        rows=db.execute("""select id,old_code,new_code,observation,following,a0,a1,b0,b1
          from events where freq='D' and ((a0=0 and b0=0) or b0=-1) order by observation,id""").fetchall()
    boundary=[list(r) for r in rows if r[7]==0]
    removed=[list(r) for r in rows if r[7]==-1]
    days=read(PRICES/'范围.json')['days']
    after=dict(zip(days,days[1:]))
    check(all(after[r[3]]==r[4] for r in rows) and len(boundary)==len({r[0] for r in boundary})==1672
          and all(r[6]>0 and r[8]>0 for r in boundary),'共同缺口分母')
    check(len(removed)==8 and {v[0] for v in removed}=={636144},'退出主档分母')
    tasks={}
    def add(day,feed,names,level):
        if day<FIRST and feed=='CNMS':return
        x=tasks.setdefault(day+feed,dict(day=day,feed=feed,stage=level,aliases=[]))
        x['aliases']=sorted(set(x['aliases']).union(names))
    for d in days:
        if '2021-09-08'<=d<='2021-10-01':
            for feed in ('CNMS','FORF'):add(d,feed,('TNT','PKKFF'),1)
    for level,pos in ((2,3),(3,4)):
        for v in boundary:add(v[pos],'CNMS',v[1:3],level)
    return dict(program=sha(SCRIPT),version=RULE,plan=sha(PLAN),snapshot=V,policy=POLICY,source=sha(file),
        programs={n:sha(SCRIPT.with_name(n+'.py')) for n in ('event_tape','issuer_basis','event_history')},
        tasks=tasks,boundary=boundary,removed=removed,unsupported_observation=sum(v[3]<FIRST for v in boundary),
        eligible=False,corrected=0)

def run(stages,limit):
    guard(OUT,4<<30)
    cfg=scope()
    (OUT/'逐日').mkdir(parents=True,exist_ok=True)
    key=save_new(OUT/'计划.json',cfg)
    left=[limit]
    print(key,Counter(r['stage'] for r in cfg['tasks'].values()),cfg['unsupported_observation'],flush=True)
    for stage in range(1,stages+1):
        refs={}
        for k,row in cfg['tasks'].items():
            if row['stage']!=stage:continue
            dest=OUT/'逐日'/(k+'.json')
            guard(dest,3<<30)
            if dest.exists():
                r=read(dest)
                p=Path(r['meta']['source']['path'])
                check(r['binding']==key and r['key']==k and sha(p)==r['meta']['source']['sha256']
                      and sha(p.with_suffix('.json'))==r['meta']['meta'],'复用 '+k)
            else:
                info=tape(row['day'],row['feed'],left)
                if info is None:
                    print('本段',stage,len(refs),'待取',k,'本次新增',limit-left[0],flush=True)
                    return
                meta,rows=info
                save_new(dest,dict(binding=key,key=k,meta=meta,hits={code:rows.get(code) for code in row['aliases']}))
            refs[k]=sha(dest)
            if len(refs)%50==0:print(stage,len(refs),k,limit-left[0],flush=True)
        check(cfg['program']==sha(SCRIPT),'程序版本')
        print(stage,len(refs),limit-left[0],save_new(OUT/('分段'+str(stage)+'.json'),
              dict(binding=key,refs=refs,eligible=False)),flush=True)
if __name__=='__main__':
    a=ArgumentParser()
    a.add_argument('--stages',type=int,choices=(1,2,3),default=3)
    a.add_argument('--fetch-limit',type=int,default=0)
    args=a.parse_args()
    check(args.fetch_limit>=0,'取件数')
    with external_output_lock(M/'公开成交参照.lock'):
        run(args.stages,args.fetch_limit)
