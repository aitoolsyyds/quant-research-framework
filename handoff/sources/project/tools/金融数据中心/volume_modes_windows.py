"""Check affected windows from the volume audit without computing any signal or return."""
from collections import defaultdict
from functools import reduce
from operator import or_
from research_quote_windows import paths,config,REPORT as PRIOR,POLICY as BASE
from volume_modes_replay import REPORT as VERIFIED
from volume_modes import (OUT as INPUT,MANUAL,add,M,V,PLAN,WORK,RULE,guard,check,sha,read,
    external_output_lock,connect,Path,persist,TemporaryDirectory,save_new)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2成交量窗口'/sha(SCRIPT)[:16]
REPORT=OUT/'影响.json'
PROOF='10d07f584c58fbf69b0be49d5c499eb9eb70a3d227ef8eb5bc42926a08428daa'
BITS={'1':'拆股口径比较之外的零量方向差异','2':'主表零量但有同码日正量报送','4':'同一对照源内部有正量和零量','8':'主表与至少一个有效对照零量方向不同','16':'对照有无效数字'}
POLICY=dict(BASE,目标='按实际读取价格日期定位成交量对照差异，仅作为事后排查。成交量不进入四个首批公式，不把量差当价格错误。',
 输出='每个受及的用途观察保留原风险、追加线索及首末引用日，单独记录未进入旧窗口的来源。其余分区按汇总核对。',
 独立验收='SQL 按输入日正向映射到决策日。Python 反查每个受及证券的每个已冻结观察。先前没有拆股口径对照的新增线索必须核对旧零量标志。',
 完成条件='首批三种行情输入的时序复核一致，差异可回溯。未提供成交凭证、正式使用或训练。')
def prepare(db):
    f,obs,pins=paths()
    add(pins,VERIFIED,PROOF);add(pins,PRIOR,'dc6800f2d1e24bbbee61c48ccc048fe2d78ab1fc9a4817a52ab06509fdf3322f')
    add(pins,SCRIPT,sha(SCRIPT));add(pins,MANUAL,read(VERIFIED)['manual'])
    name='异常和对照.parquet'
    db.read_parquet(add(pins,VERIFIED.parent/name,read(VERIFIED)['files'][name])).create_view('cases0')
    db.read_parquet(f).create_view('q0')
    files=[]
    for y,h in read(PRIOR)['parts'].items():
        p=PRIOR.parent/y/'核对.json'
        add(pins,p,h)
        files.append(add(pins,p.parent/'观察风险.parquet',read(p)['files']['观察风险.parquet']))
    db.read_parquet(files).create_view('obs')
    _,days=config()
    check(len(days)==len(set(days))==3018 and days[0]=='2014-01-02' and days[1007]=='2018-01-02' and days==sorted(days),'种子')
    q=db.execute
    q('create temp table cal as select unnest(?) d,unnest(?) i',[days,list(range(len(days)))])
    q('create temp table months as select max(i) i,row_number() over(order by max(i)) m from cal group by left(d,7)')
    q("""create temp table points as select id,d,i,m,c.ticker,c.primary_zero,c.modes,c.volume,
       c.identity_hint,(new_signal::int+2*positive_report::int+4*vendor_conflict::int+
       8*different_zero::int+16*contains(modes,'I')::int) as mask0,q.primary_zero qzero,
       q.identity_hint qhint from cases0 c join q0 q on c.permaticker::int=q.id and c.date=q.d
       join cal using(d) left join months using(i) where c.product='stocks' and not c.control_row""")
    check(q("""select count(*),count(distinct(id,d)),countif(qzero is distinct from primary_zero or qhint is distinct from identity_hint),
         countif(mask0=0),countif(mask0&1>0) from points""").fetchall()==[(6729,6729,0,0,182)],'同日线索')
    q("""create temp table obs0 as select id,d,i,m,monthly,a_risk,b_risk from obs
          join cal using(d) left join months using(i) semi join points using(id)""")
    check(q("""select count(*),count(distinct (id,d,monthly)),countif(monthly and m is null)
         from obs left join cal using(d) left join months using(i)""").fetchall()==[(7612689,7612689,0)],'观察分母')
    return days,pins
def forward(db):
    db.execute("""create temp table links as
        select o.id,o.d,'ROC10' purpose,p.d source_day,p.mask0,o.a_risk risk from obs0 o join points p on
           o.id=p.id and (o.i=p.i or o.i=p.i+10) where not o.monthly
        union all select o.id,o.d,'NATR14',p.d,p.mask0,o.b_risk from obs0 o join points p on
           o.id=p.id and o.i>=p.i and (o.i>=1007)=(p.i>=1007) where not o.monthly
        union all select o.id,o.d,'MOM12_1',p.d,p.mask0,o.a_risk from obs0 o join points p on
           o.id=p.id and o.m between p.m+1 and p.m+12 where o.monthly""")
    db.execute("""create temp table affected as select id,d,purpose,bit_or(mask0) as bits0,min(source_day) as first_day,
         max(source_day) as last_day,count(*) as positions,min(risk) as old_risk,false eligible
         from links group by 1,2,3""")
    db.execute("""create temp table pointscope as select p.*,coalesce(x.n,0) as usage_count from points p left join
        (select id,source_day,count(*) n from links group by 1,2) x on p.id=x.id and p.d=x.source_day""")
def independent(db,days):
    import bisect
    q=db.execute
    positions={v:k for k,v in enumerate(days)}
    split=positions['2018-01-02']
    ends=list({d[:7]:d for d in days}.values())
    months={d:k for k,d in enumerate(ends)}
    index=defaultdict(dict)
    for i,d,mask in q('select id,d,mask0 from points').fetchall():index[i][d]=mask
    dates={k:sorted(v) for k,v in index.items()}
    impact={(i,d,k):(mask,f,l,n,old) for i,d,k,mask,f,l,n,old in q('select * exclude(eligible) from affected').fetchall()}
    expected=len(impact)
    covered=0
    for i,d,m,first,second in q('select id,d,monthly,a_risk,b_risk from obs0').fetchall():
        used=index[i];days0=dates[i];pos=positions[d]
        sets=[('MOM12_1',ends[months[d]-12:months[d]],first)] if m else [
           ('ROC10',[days[pos-10],d],first),
           ('NATR14',days0[bisect.bisect_left(days0,days[split if pos>=split else 0]):bisect.bisect_right(days0,d)],second)]
        for k,seq,risk in sets:
            found=[v for v in seq if v in used]
            actual=impact.pop((i,d,k),None)
            if not found:
                check(actual is None,'多计')
                continue
            bits=reduce(or_,(used[v] for v in found))
            check(actual==(bits,found[0],found[-1],len(found),risk),'日期范围')
            check(not bits&3 or risk&32,'原零量标记')
            covered+=1
    check(not impact and expected==covered,'用途反查')
    return covered
def run():
    guard(OUT,5<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        days,pins=prepare(db)
        forward(db)
        n=independent(db,days)
        q=db.execute
        stats=dict(windows=7612689,checked=n,by_purpose=[list(r) for r in q("""select purpose,count(*),countif(bits0&1>0),
           countif(bits0&2>0),countif(bits0&4>0),countif(bits0&8>0),countif(bits0&16>0),countif(old_risk&96=0)
           from affected group by 1 order by 1""").fetchall()],points=list(q("""select count(*),countif(usage_count>0),
             countif(mask0&1>0),countif(mask0&1>0 and usage_count>0),countif(mask0&1>0 and usage_count>0 and identity_hint='HISTORY_DIFFERS'),
             countif(mask0&4>0 and usage_count>0) from pointscope""").fetchall()[0]))
        files=persist(db,Path(tmp),[('用途窗口','affected','purpose,id,d'),('交易日期','pointscope','id,d')])
        for k,h in files.items():
            f=OUT/k
            if not f.exists():(Path(tmp)/k).rename(f)
            check(sha(f)==h,'写回')
        check(all(sha(Path(k))==h for k,h in pins.items()),'输入变化')
        print(REPORT,save_new(REPORT,dict(files=files,source=pins,policy=POLICY,bits=BITS,stats=stats,
            snapshot=V,version=RULE,plan=sha(PLAN),manual=sha(MANUAL),eligible=False,applied=False)),stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'成交量观察窗口.lock'):run()
