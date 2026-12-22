"""Replay the membership hints from source rows and look for Nasdaq events missing from the action-driven screen."""
from research_same_day import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,SNAP,save_new,connect,
   VERSION,TemporaryDirectory,persist,POLICY as BASE,REPORT as PRIOR,DEST as SRC,inputs,FILES,DATES)
from research_delivery_check import raw
from nasdaq_cross import STATUS,INDEP,SCOPE
from collections import defaultdict
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'交易所反查判定日'
REPORT=DEST/'判定日市场状态.json'
POLICY=dict(BASE,目标='从原包复核归属，独立从Nasdaq证券状态表反查观察日，找出仅查公司行动会漏掉的提示。',
 范围='全部同日身份提示，2024年初至2026年1月2日的实际判定日全部观察，按原页行号保留每个独立市场事件。',
 输入='供应商两个原始ZIP、历史标识、已核验的交易所三段市场状态表、日月判定键。',
 判断规则='原事件逐行还原两侧。交易所按证券历史代码与生效日精确匹配。暂停、删除单查，预告、新增、其他状态保留原类别。',
 业务边界='交易所代码碰撞、产品类别、身份和时点必须另核。对照范围以外不推断。状态匹配不能证明盘中成交或供应商当日送达。',
 输出='原始事件对应行、市场事件反查、日期覆盖。停牌与删除独立列出。所有行禁止直接发布。',
 独立验收='复读页面原件摘要，分别核首次上市、最后报价、跨身份、同日不同观察和同码不同期。',
 完成条件='双方原始键数与重复项可回查。明确不在交易所数据窗口的部分。')
PROOFS=['9f49d18d34d9a7d455b4bde6093b3d57fb7daa49ac6540e462c6c46bb51383e5','7f0e0074e23f9c756d6f7a211fe5f03f7dd35148ec21ec7d1868b5a341ddae08','db2154fed38cb98783429bc9275d44dba901f0971a69b6fc82aeefdca979384a']
def bind(db):
    pins=inputs(db)
    def add(p,h):
        check(sha(p)==h,'来源变化 '+p.name);pins[str(p)]=h
    add(PRIOR,'96a6db1d291290090ec8ba00dd64abb558d924a17927a589d13e317b4d57537e')
    add(SCRIPT.with_name('research_same_day.py'),read(PRIOR)['program'])
    for name,k in [('c','事件双侧'),('days','判定日归属'),('obs','原始观察')]:
        p=SRC/(k+'.parquet');add(p,read(PRIOR)['files'][p.name]);db.read_parquet(str(p)).create_view(name)
    records=[]
    for (lo,hi),h in zip(SCOPE[1:],PROOFS,strict=True):
        f=INDEP/(lo+'.json');add(f,h)
        v=STATUS/f.name;add(v,read(f)['window']);data=read(v)
        check([data['start'],data['stop']]==[lo,hi] and read(f)['script']==sha(SCRIPT.with_name('nasdaq_status_check.py')),'交易所')
        for item in data['pages']:
            p=Path(item['file']);add(p,item['sha256']);add(p.with_suffix('.json'),item['proof'])
        records.extend([[lo,*row] for row in data['records'] if row[2]<='2026-01-02'])
    db.execute("""create temp table nas as select unnest(?) window_start,unnest(?) page,unnest(?) line_no,
       unnest(?) asof_day,unnest(?) sym,unnest(?) issuer,unnest(?) event_type,unnest(?) note1,unnest(?) note2,unnest(?) note3""",
       [list(x) for x in zip(*records)])
    return pins
def replay(db):
    q=db.execute
    tick={};owners=set()
    for pos,r in enumerate(raw('tickers'),2):
        if r['table']!='stocks':continue
        i=int(r['permaticker']);s=r['ticker']
        check(i not in owners and s not in tick,'冲突')
        tick[s]=(i,pos,r['firstpricedate'],r['lastpricedate']);owners.add(i)
    targets={(i,d):(s,lo,hi,own,origin,dest,kind) for i,d,s,lo,hi,own,origin,dest,kind in q(
       'select id,asof_day,symbol,first_price,last_price,own,origin,target,kind from days').fetchall()}
    rows=[];direct=defaultdict(set);venues=defaultdict(dict)
    for line,a in enumerate(raw('actions'),2):
        k=a['action'];t=a['ticker'];u=a['contraticker'];d=a['date']
        if k in {'dividend','spinoffdividend','adrratiosplit','split','relation','sicchangeto','sicchangefrom'}:continue
        for s in {t,u}:
            if s in ('','N/A') or s not in tick:continue
            i,pos,lo,hi=tick[s];key=i,d
            if key not in targets:continue
            check((s,lo,hi)==targets[key][:3],'行情边界')
            if t==s:
                direct[key].add((k,u))
                if k in ('exchangefrom','exchangeto'):venues[key][k]=a['contraname']
            rows.append((i,d,pos,line,s,k,u if t==s else t,'direct' if t==s else 'other'))
    q("""create temp table ledger as select unnest(?) id,unnest(?) asof_day,unnest(?) ticker_line,
       unnest(?) action_line,unnest(?) symbol,unnest(?) as action,unnest(?) other,unnest(?) leg""",[list(x) for x in zip(*rows)])
    a='select distinct id,asof_day,symbol,action,other,leg from ledger';b='select id,asof_day,symbol,action,other,leg from c'
    check(not q(f'({a} except all {b}) union all ({b} except all {a}) limit 1').fetchall(),'D007')
    for key,(_,lo,hi,n,origin,dest,kind) in targets.items():
        acts={k for k,u in direct[key]};venue=venues[key];d=key[1]
        expected='OTHER_DIRECT'
        if 'tickerchangeto' in acts:expected='RENAME'
        if 'exchangeto' in acts:expected='TRANSFER'
        if 'listed' in acts:expected='FIRST_TRANSFER' if 'exchangeto' in acts else 'FIRST'
        if 'delisted' in acts:expected='LAST'
        if not acts:expected='SECONDARY_ONLY'
        check((len(direct[key]),venue.get('exchangefrom'),venue.get('exchangeto'),expected)==(n,origin,dest,kind)
              and ('listed' not in acts or lo==d) and ('delisted' not in acts or hi==d),'分组')
    check(q("""select count(*),countif(o.id is null or p.id is null or o.eligible)
       from obs o full join (select * from panel semi join ledger using(id,asof_day)) p
       using(id,d,monthly,asof_day,cutoff_utc,a_state,b_state)""").fetchall()==[(7949,0)],'观察')
def match(db):
    q=db.execute
    q("""create temp table covered as select p.*,i.sym,i.lo,i.hi from panel p left join intervals i on
       i.id=p.id and i.lo<=p.asof_day and p.asof_day<i.hi where p.asof_day between '2024-01-01' and '2026-01-02'""")
    check(q("select count(*),count(distinct(id,d,monthly)),countif(sym is null) from covered").fetchall()==[(1424787,1424787,0)],'覆盖')
    q("""create temp table linked as select c.*,n.* exclude(asof_day,sym),o.attribution,o.kind,
       coalesce(f.id_change,false) id_change,coalesce(f.adjustment,false) adjustment,
       f.id is not null any_hint,event_type in ('Issue Deletions','Issue Suspensions') urgent,
       false eligible from covered c join nas n using(sym,asof_day)
       left join obs o using(id,d,monthly,asof_day) left join alerts f using(id,d,monthly,asof_day)""")
    check(not q("""select * from linked where id_change<>(attribution is not null) or eligible or known_from is not null""").fetchall(),'事件')
    return [list(x) for x in q("""select event_type,count(*),count(distinct (id,asof_day)),countif(monthly),
      count(distinct (id,asof_day)) filter(where not id_change),count(distinct (id,asof_day)) filter(where not any_hint)
      from linked group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=bind(db);replay(db);stats=match(db)
        files=persist(db,Path(tmp),[('公司行动行号','ledger','id,asof_day,action_line,leg'),
          ('市场交集','linked','id,asof_day,monthly,window_start,page,line_no')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,columns=['event_type','observations','keys','monthly','no_identity','no_hint'],
           scope=1424787,outside=7612689-1424787,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
