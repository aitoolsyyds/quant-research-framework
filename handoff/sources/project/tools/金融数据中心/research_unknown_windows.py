from issuer_spells_audit import (REPORT as AUD,M,O,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,VERSION,
    TemporaryDirectory,persist,POLICY as BASE)
from issuer_spells_clock import PACKAGE,RECEIPT
from research_gp_exposure import F,ROLES
from zipfile import ZipFile
from decimal import Decimal
from review_amounts import clean,rows
from datetime import datetime
import json,re
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
from research_unknown_roles import REPORT as ROLE,UN,NOTE,CAL,csv,gzip,sources
from research_unit_quotes import REPORT as QQ
from research_ads_independent import REPORT as QUEUE
from sec_class_prices import SRC
from sec_share_lookback import REPORT as LOOK
DEST=OUT/'未知股类与实际价格引用'
REPORT=DEST/'旧用途端点及递推窗口.json'
POLICY=dict(BASE,目标='核实股票池里资格未知的时点是否进入后来价格窗口，单独标识提前交易和来源差异。',
 范围='所有日月未知判定日，528份旧试算中的价格引用和NATR递推时段，四个用途所有原键；股类身份只作提示。',
 输入='旧试算和原文件行号、公共价格分桶、全部资格未知、旧用途复验集合、股类切换公告和独立价格。',
 判断规则='按证券号和报价日期精确连接。日频窗口判定对应交易日，不用未知表的观察日冒充报价日期。月末与日频同判定去重。ROC两端取close，动量12个位置取closeadj。递推以种子日起至实际观察日闭区间求交，缺种子保留为潜在依赖。',
 容差='有行号的价格必须以相同原价、日期、代码和证券编号回到原文件。无有效旧数值与原价缺失分别记录。',
 业务边界='未知当日不能预测证券不合格。窗口重合只是复查范围，非已知错误、收益、成交或授权。不得用当前主档、月末报送或未来证据选股。',
 输出='报价点及位置、窗口去重交集、直接与潜在影响、可逆复验并集和控制统计。历史财务输入按原时点链另审。',
 独立验收='原始列位置、原报价分桶、试算三者逐一核对。按原日历和区间独立重建窗口，旧键和新增键双向差检。')
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(UN,'8a293358f59358b17c96c456cd9922ae8ab9872c4b4e9ac95d4c4e12a2f02550',[('未知状态','u')]),
      (NOTE,'298d1ba2f09adff7a8528fb6f75eb43014a7de49b5cab9649f8fed5ba81c41cc',[('缺口交叉','g')]),
      (QUEUE,'100b40d5fef2a384d4cd14fb86ab41c3fd0c997dbad2572956a532ccc89ab4b9',[('复验并集','priorq')]),
      (LOOK,'3f9d04aa5cc4c6c8c2ee20c81b82d6e86977b39f4b43435355710544e371a763',[])])
    ref=read(LOOK)['source']
    def pin(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,'依据 '+p.name);return p
    pin(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    with gzip.open(CAL,'rt') as f:ds=[z['session_date'] for z in csv.DictReader(f)]
    months=list({d[:7]:d for d in ds}.values())
    q('create temp table mm as select unnest(?) dt,unnest(?) points0',[months[12:],[months[j-12:j] for j in range(12,len(months))]])
    q("create temp table dd as select unnest(?) dt,unnest(?) nxt,unnest(?) lag0",[ds[10:-1],ds[11:],ds[:-11]])
    binding=pin(SRC/'范围.json','23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e')
    for lane in ['price188','month56','price77','fiscal']:
        paths=[str(pin(Path(x['output']['path']),x['output']['sha256'])) for x in read(binding)['files'].values() if x['lane']==lane]
        check(len(set(paths))==len(paths)==132,'批次')
        db.read_parquet(paths,hive_partitioning=False).create_view(lane)
    i=O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json'
    m=Path(read(pin(i,ref[str(i)]))['price']['path'])
    info=read(pin(m,ref[str(m)]));p=Path(info['source']['path']);pin(p,ref[str(p)])
    paths=[str(pin(Path(z['path']),ref[z['path']])) for z in info['partitions']]
    db.read_parquet(paths,hive_partitioning=False).create_view('trial')
    q("""create temp table exposure as with all0 as (select distinct id,asof_day dt,sym,why from u)
       select id,dt,sym,why,row_number() over(partition by id order by dt) seq0 from all0""")
    check(not q("select id,dt from exposure group by all having count(*)<>1 limit 1").fetchall(),'日月交集')
    q("""create temp table ref0 as with roc as (
       select split_part(security_id,':',2)::int id,observation_date d,nxt asof_day,'ROC10' purpose,
       modeled_roc_pct is not null valued,unnest([lag_day,observation_date]) dt,unnest([lag_close,current_close]) val0,
       unnest([lag_source_row_id,current_source_row_id]) pos,lag_day=lag0 aligned from price188 join dd on observation_date=dt),
       mom as (select split_part(security_id,':',2)::int id,observation_date d,observation_date asof_day,'MOM12_1' purpose,
         modeled_return is not null valued,unnest(points0) dt,unnest(closeadj) val0,unnest(source_row_ids) pos,
         len(source_row_ids)=12 and len(closeadj)=12 aligned from month56 join mm on observation_date=dt)
       select x.*,e.why,e.sym from (from roc union all from mom) x join exposure e using(id,dt)""")
    q("""create temp table original as select file_row_number pos,ticker,date::varchar dt,close,closeadj
       from read_parquet(?,file_row_number=true) semi join (select distinct pos from ref0) r on file_row_number=r.pos""",[str(p)])
    return pins
def assess(db):
    q=db.execute;facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table detail as with risky as (
       select distinct id,asof_day dt,share0,has_share,price_hint,kb_close,unit_close,rawclose,amt,finding from g)
       select r.*,t.ticker,t.source_row_id bucket_pos,o.ticker raw_name,o.dt raw_date,
         if(r.purpose='ROC10',o.close,o.closeadj)::double original,
         if(r.purpose='ROC10',t.close,t.closeadj) bucket_price,g.share0,g.has_share,g.price_hint,g.kb_close,g.unit_close,g.rawclose,
         g.finding,previous0.id is not null known0,false eligible
       from ref0 r left join trial t on t.permaticker=r.id and t.date=r.dt::date
       left join original o on o.pos=r.pos left join risky g on r.id=g.id and r.dt=g.dt
       left join priorq previous0 on (r.id,r.d,r.purpose)=(previous0.id,previous0.d,previous0.purpose)""")
    check(facts("""select count(*)-count(distinct(id,d,purpose,dt)),countif(not aligned or (valued and pos is null)
      or (pos is not null and (bucket_pos is distinct from pos or original is distinct from val0 or bucket_price is distinct from val0
         or raw_name is distinct from ticker or raw_date is distinct from dt))) from detail""")==[[0,0]],'原行情')
    q("""create temp table recur as with base as (
       select split_part(security_id,':',2)::int id,observation_date d,nxt asof_day,seed_date seed0,
         first_missing_day,modeled_natr_pct is not null valued from price77 join dd on dt=observation_date
         where observation_date>=seed_date and security_id in (select distinct 'SHARADAR:'||id from exposure)),
       upper0 as (select b.*,e.dt last_hit,e.seq0 hi from base b asof join exposure e on e.id=b.id and b.d>=e.dt where e.dt>=b.seed0),
       hits as (select u.*,e.dt first_hit,e.seq0 lo from upper0 u asof join exposure e on e.id=u.id and u.seed0<=e.dt)
       select h.*,hi-lo+1 n, p.id is not null known0,false eligible from hits h left join priorq p
        on h.id=p.id and h.d=p.d and p.purpose='NATR14'""")
    check(not q("select 1 from recur where n<1 or first_hit<seed0 or first_hit>last_hit or last_hit>d limit 1").fetchall(),'递推')
    q("""create temp table affected as select id,d,asof_day,purpose,valued,known0,count(*) points0,
       count(pos) recorded,count(share0) alerts,false eligible from detail group by all
       union all select id,d,asof_day,'NATR14',valued,known0,n,null,null,false from recur""")
    q("""create temp table merged as select id,d,asof_day,purpose,true previous0,false eligible from priorq union all
        select id,d,asof_day,purpose,false,false from affected where not known0""")
    check(facts('select count(*)-count(distinct(id,d,purpose)),countif(previous0),countif(eligible) from merged')==[[0,250392,0]],'复验队列')
    return dict(points=facts("""select purpose,count(*),count(pos),countif(valued),count(share0),countif(share0 is not null and valued)
        from detail group by all order by 1"""),uses=facts("""select purpose,count(*),countif(valued),countif(known0),countif(valued and not known0)
        from affected group by all order by 1"""),total=facts('select count(*),countif(not previous0) from merged'),
      conflicts=facts("""select share0,dt,purpose,count(*),countif(valued) from detail where price_hint='UNIT_CLOSE_ONLY' group by all order by 1,2,3"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('价格引用','detail','id,d,purpose,dt'),('递推范围','recur','id,d'),('实际影响','affected','id,d,purpose'),('复验并集','merged','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
