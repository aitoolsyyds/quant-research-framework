"""Use original CNMS submissions to confirm spelling and distinct reported activity only."""
from decimal import Decimal
from event_tape import ROOT,URL,HEAD,csv
from research_pair_impact import REPORT as IMP,RAW
from research_pair_raw import BOTH
from daily_tape_rows import OUT as PRIOR
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'同日报送'
REPORT=DEST/'开收盘冲突报送佐证.json'
POLICY=dict(BASE,目标='对重点交易日同时查两个代码的监管报送。比较同日正常对照。仅辅助查交易和身份。',
 范围='全部50条优先核查日线与其40个日期上的四价匹配自身且双方区间不交对照。只查CNMS，旧索引存在的日期另对账。',
 输入='原始FINRA CNMS、已复验旧全行索引、证券配对证据、独立日线原件定位。',
 判断规则='仅相同交易日、代码完全一致和正量报送才记出现。两个代码各有报送加强同日并存证据。不换代码、不推定未报送等同于无成交。',
 业务边界='日报为部分交易，不提供成交价、全市场总量、首次可见时间或发行人证明。不得据此更正价格或判断旧资格通过。',
 输出='双侧行号、正量报送和控制范围。保留无独立报送的全部位置。',
 独立验收='原件头尾与每行日期、重复、数值和市场。历史分段索引逐键对照。另以字节逐行回读。',
 完成条件='逐日合计、范围、旧索引、新增日报及双侧状态对账。不作发布。')
PREVIOUS=['ef2cdf53294a260a88605fb65eb95765afc68ef7d8b8f125275d60d258712480',
 '5c52cf7cc6ff6af230f10e653640765c1408c6669acc84a0f7cbaf8a8423a22e',
 'a4c520e002ef9bf3fb6b29e43b693723ac1e3de3b348ffe16999d57060d45986',
 'f87e2ae44ce2af2407b3b8c38d3453bc5dc676b7ffe9f9f30e1c5208b89d3331']
EXTRA={'2025-10-21':'d910caf789d6d827a6305bc284db30f2ddae3c13e93582e446c993bb60b4ec34',
 '2025-08-05':'f51a2b5e371365c166e30a694984fd4abe55a98bcb554d350b169eb46b660a71',
 '2020-11-06':'cf58efe5bf88974943950669c2a984f85e324f36534ea9d95fecda361990f2f9',
 '2020-11-05':'9ce004cd41f166468256d6b59293c6c20e47c4de0453683f1cf873de88d89b34',
 '2020-11-04':'f499523f96c5ccf7d93acf3f2f190e8993148cc0d0da8a16585280e766f37987'}
def init(db):
    pins={};q=db.execute
    def add(p,h):
        check(sha(p)==h,'原件 '+p.name);pins[str(p)]=h
    for doc,digest,name,view in [(IMP,'703e93894374cf561705594ddb8b43565358e6fcfc85a31c82901ae4a30aaef1','重点交易日','hot'),
         (RAW,'cf7446dfe34acd643de4dbc0c5790d9e2b450f6aa6a0455e2a5f674139354eec','日线独立复核','bars'),
         (BOTH,'d31d6adec68b2db8f856c2a2f032766583b429ac06597924f0ffa24d08085225','两侧价格','prices')]:
        add(doc,digest);p=doc.parent/(name+'.parquet');add(p,read(doc)['files'][p.name]);db.read_parquet(str(p)).create_view(view)
    paths=[]
    for i,h in enumerate(PREVIOUS,1):
        r=PRIOR/str(i)/'回查.json';add(r,h);f=r.parent/'逐键.parquet';add(f,read(r)['file']);paths.append(str(f))
    db.read_parquet(paths).create_view('prev')
    q("""create temp table requested as select b.*,b.other_bar priority,p.vol,p.own_v,p.alt_v
      from bars b join prices p using(id,dt) where b.separate_ranges and (b.own_bar or b.other_bar)
        and dt in (select dt from hot)""")
    dates={dt for dt, in q('select distinct dt from hot').fetchall()}
    check(len(dates)==40 and set(EXTRA)<=dates,'日历')
    items=[];totals=[]
    for dt in sorted(dates):
        short=dt.replace('-','');p=ROOT/('CNMSshvol'+short+'.txt')
        if dt=='2025-10-01':add(p,'1b769f782496d133a4a55f69bdfef9d0e08a9fbd1446f5bb8971a0a46673120a')
        meta=p.with_suffix('.json');v=read(meta)
        add(meta,sha(meta));add(p,v['sha256'])
        check(v['path']==str(p) and v['url']==URL+p.name and (dt not in EXTRA or EXTRA[dt]==v['sha256']),'来源')
        with p.open(encoding='ascii',newline='') as f:rows=list(csv.reader(f,delimiter='|',strict=True))
        check(rows[0]==HEAD and rows[-1]==[str(len(rows)-2)],'日报结构')
        seen=set()
        for idx,(day,t,s,e,total,market) in enumerate(rows[1:-1],2):
            check(day==short and t and t not in seen and market and market!='O','报送键')
            seen.add(t)
            check(all(Decimal(k).is_finite() and Decimal(k)>=0 for k in (s,e,total)),'报送量')
            items.append((dt,t,idx,total))
        totals.append((dt,len(seen),dt in EXTRA))
    q('create temp table tally as select unnest(?) dt,unnest(?) rows_n,unnest(?) new_file',[list(s) for s in zip(*totals)])
    q('create temp table parsed as select unnest(?) dt,unnest(?) symbol,unnest(?) line,unnest(?) reported',[list(s) for s in zip(*items)])
    return pins
def assess(db):
    q=db.execute
    q("""create temp table legacy as select d dt,symbol,reported from prev where feed='CNMS' and d in (select dt from tally)""")
    check(q('select count(distinct dt) from legacy').fetchall()==[(34,)],'重用日期')
    check(not q("""select 1 from legacy l full join (select p.* from parsed p join tally using(dt) where not new_file and dt<>'2025-10-01') r
           using(dt,symbol) where l.reported is distinct from r.reported limit 1""").fetchall(),'旧件逐行')
    q("""create temp table outcome as select r.id,r.dt,r.sym,r.peer_sym,r.source_line,r.raw_line,r.priority,
        a.line own_line,b.line other_line,a.reported own_total,b.reported other_total,
        coalesce(a.reported::decimal(30,8)>0,false) reported_own,
        coalesce(b.reported::decimal(30,8)>0,false) reported_other,
        r.vol=r.alt_v volume_like_other,r.vol=r.own_v volume_like_own,
        false eligible from requested r left join parsed a on a.dt=r.dt and a.symbol=r.sym
        left join parsed b on b.dt=r.dt and b.symbol=r.peer_sym""")
    check(q('select count(*),count(distinct(id,dt)),countif(priority) from outcome').fetchall()==[(838,838,50)],'分母')
    return dict(rows=q('select sum(rows_n) from tally').fetchall()[0][0],
        support=[list(r) for r in q("""select priority,count(*),countif(reported_own and reported_other),
        countif(reported_own and not reported_other),countif(reported_other and not reported_own),
        countif(not reported_own and not reported_other),countif(reported_own and reported_other and volume_like_other)
        from outcome group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('报送对照','outcome','id,dt'),('日报范围','tally','dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
