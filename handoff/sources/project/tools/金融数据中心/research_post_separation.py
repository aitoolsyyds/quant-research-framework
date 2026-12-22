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
from research_separation_windows import REPORT as W,EV,WIN,FIL,SRC,LEDGER,BRANCH,csv,gzip,CAL,sources
from collections import defaultdict
DEST=OUT/'代码切换后独立双价'
REPORT=DEST/'切换后报价和遗漏依赖.json'
POLICY=dict(BASE,目标='核对单位切换后仍匹配组合单位的报价，找出只查未知资格而遗漏的使用键。',
 范围='D007拆分后代码段与2014至2025交集，原始日线两侧所有可取代码，旧用途价格端点与递推。观察日以旧输入实际日历为准。',
 输入='全期事件、已验证旧行情分桶、独立未调整Kibot日线和全部三类试算、原复验并集。',
 判断规则='按永久编号、历史有效段及相同日期精确取值，原未调整收盘与单位相等、与普通股不等且各自有正量才进重点清单；无两价和同价另记。代码证据冲突单列。',
 容差='十进制同值，报送范围未核实前禁止替换。原有值和缺值分开，递推从原种子至观察日闭区间。',
 业务边界='风险样本不推定为供应商错误。后续更名、其他代码占用、对手报价缺失均不推断。来源可疑不自动更正。缺价不代表不交易。',
 输出='各区间逐日覆盖、同日双价、独立核验线索、旧用途依赖及并集。回退时保留原键和差集。',
 独立验收='用初始原文件按行重验双价，按实际价格位置反查两端及月末，递推用闭区间交叉检查；差集与旧队列分开。')
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(EV,'f17dec79f0b26965639285173b9cdf1cdfe835ea18a0e29d4c5ea113cae7befd',[('全期拆分','events0')]),
       (WIN,'a777699527390bcd6e244a7f4d8289f525fd5329f9a7bad257a385d42a5d50f6',[('复验并集','q0')]),
       (W,'7d22f6a7748f42b84ef8028eda6afc3e34ae5cdc34e2e571e09731f1150b5d24',[('原始价格','known')])])
    ref=read(W)['source']
    def pin(p,h=None):
        pins[str(p)]=sha(p);check(pins[str(p)]==(h or ref[str(p)]),p.name);return p
    with gzip.open(pin(CAL),'rt') as f:days=[x['session_date'] for x in csv.DictReader(f)]
    q("""create temp table dates as select dt,lead(dt) over(order by dt) nxt,
        max(dt) over(partition by dt[:7])=dt monthend from (select unnest(?) dt)""",[days])
    index=pin(O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json')
    info=read(pin(Path(read(index)['price']['path'])))
    db.read_parquet([str(pin(Path(x['path']))) for x in info['partitions']],hive_partitioning=False).create_view('bars')
    records=read(pin(SRC/'范围.json'))['files'].values()
    for lane in ['price188','price77','month56']:
        db.read_parquet([str(pin(Path(x['output']['path']))) for x in records if x['lane']==lane],hive_partitioning=False).create_view(lane)
    q("""create temp table segments as select * from events0 where start0<='2025-12-31' and hi>'2014-01-01'""")
    q("""create temp table panel0 as select e.event_line,e.id,e.unit0,e.share0,e.start0,e.hi,e.early_change,e.names0,e.ticker,
        d.dt,d.monthend,p.ticker original,p.source_row_id pos,p.closeunadj raw0,p.volume vol,p.high,p.low,p.open,p.close
        from segments e join dates d on d.dt>=e.start0 and d.dt<e.hi and d.dt between '2014-01-01' and '2025-12-31'
        left join bars p on p.permaticker=e.id and p.date=d.dt::date""")
    led=pin(LEDGER)
    with led.open() as f:known={x['symbol']:x for x in map(json.loads,f) if x['adjustment_mode']=='raw'}
    spans=defaultdict(list)
    for s,a,b in q('select unnest([share0,unit0]),greatest(start0,\'2014-01-01\'),least(hi,\'2026-01-01\') from segments').fetchall():
        spans[s].append((a,b))
    rec=[];seen=set()
    for sym,dates in sorted(spans.items()):
        p=BRANCH/'raw/kibot/raw'/(sym+'.csv')
        if sym not in known:
            check(not p.exists(),'未登记')
            continue
        z=known[sym];check(z['status']=='downloaded' and p.resolve()==Path(z['path']).resolve(),'原件')
        pin(p,z['sha256'])
        with p.open() as f:
            for line,row in enumerate(csv.reader(f),1):
                m,d,y=row[0].split('/');dt=y+'-'+m+'-'+d
                if not any(a<=dt<b for a,b in dates):continue
                check((sym,dt) not in seen,'独立重复')
                seen.add((sym,dt));rec.append((sym,dt,line,*row[1:]))
    q("""create temp table kb as select unnest(?) sym,unnest(?) dt,unnest(?) line0,unnest(?) o,unnest(?) h,unnest(?) l,
       unnest(?) c,unnest(?) v""",[list(x) for x in zip(*rec)])
    q("create temp table registered as select unnest(?) sym",[sorted(set(known)&set(spans))])
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table audit as with joined as (
      select p.*,s.line0 share_line,u.line0 unit_line,s.c share_close,u.c unit_close,s.v share_volume,u.v unit_volume,
        p.share0 in (select sym from registered) share_file,p.unit0 in (select sym from registered) unit_file,
        s.c::decimal(30,12)=p.raw0::decimal(30,12) ms,u.c::decimal(30,12)=p.raw0::decimal(30,12) mu
      from panel0 p left join kb s on s.sym=p.share0 and p.dt=s.dt left join kb u on u.sym=p.unit0 and u.dt=p.dt)
      select *,case when early_change then 'IDENTITY' when pos is null then 'NO_ROW' when raw0 is null then 'NO_PRICE'
        when share_line is null or unit_line is null then 'NOT_BOTH'
        when not (coalesce(vol,0)>0 and share_volume::decimal(30,6)>0 and unit_volume::decimal(30,6)>0) then 'ZERO'
        when ms and mu then 'SAME' when ms then 'SHARE' when mu then 'UNIT' else 'NEITHER' end result0,
        false eligible from joined""")
    check(facts('select count(*),count(distinct(id,dt)),count(distinct event_line) from audit')[0][2]==1224 and
        not q('select id,dt from audit group by all having count(*)>1 limit 1').fetchall(),'区间')
    q("""create temp table suspects as select a.*,k.id is not null previous_dt
        from audit a left join known k using(id,dt) where result0='UNIT'""")
    check(facts("select count(*) from suspects where id=645202 and dt='2025-11-03' and raw0=10.39 and share_close::decimal(30,12)=10.15")==[[1]],'BLZR')
    q("""create temp table refs as with r as (
        select split_part(security_id,':',2)::int id,observation_date d,'ROC10' purpose,modeled_roc_pct is not null valued,
         unnest([lag_source_row_id,current_source_row_id]) pos,unnest([lag_day,observation_date]) dt
        from price188 where security_id in (select 'SHARADAR:'||id from suspects)),
        s as (select split_part(security_id,':',2)::int id,observation_date d,'MOM12_1' purpose,modeled_return is not null valued,
         unnest(source_row_ids) pos from month56 where security_id in (select 'SHARADAR:'||id from suspects)),
        n as (select split_part(security_id,':',2)::int id,observation_date d,seed_date seed0,modeled_natr_pct is not null valued
         from price77 where security_id in (select 'SHARADAR:'||id from suspects))
       select r.*,p.event_line from r join suspects p using(id,dt,pos)
       union all select s.*,p.dt,p.event_line from s join suspects p using(id,pos)
       union all select n.id,n.d,'NATR14',n.valued,p.pos,p.dt,p.event_line from n join suspects p on n.id=p.id and p.dt between n.seed0 and n.d""")
    q("""create temp table effect as select r.id,r.d,if(r.purpose='MOM12_1',r.d,t.nxt) asof_day,r.purpose,
        r.valued,count(*) points0,p.id is not null known0,false eligible from refs r join dates t on t.dt=r.d left join q0 p
        on r.id=p.id and r.d=p.d and r.purpose=p.purpose group by all""")
    q("""create temp table queue1 as select id,d,asof_day,purpose,true previous0,false eligible from q0 union all
        select id,d,asof_day,purpose,false,false from effect where not known0""")
    check(facts('select count(*)-count(distinct(id,d,purpose)),countif(previous0),countif(eligible) from queue1')==[[0,722799,0]],'原键')
    return dict(status=facts('select result0,count(*),count(distinct id) from audit group by 1 order by 1'),
      total=facts('select count(*),count(pos),countif(share_file and unit_file),countif(share_line is not null and unit_line is not null) from audit'),
      hits=facts('select count(*),countif(previous_dt),countif(dt=start0),count(distinct id) from suspects'),
      impact=facts('select purpose,count(*),countif(valued),countif(not known0 and valued),countif(not known0) from effect group by 1 order by 1'),
      merged=facts('select count(*) from queue1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('代码段','segments','event_line'),('独立日线','kb','sym,dt'),('全段核查','audit','id,dt'),('待核报价','suspects','id,dt'),('位置依赖','refs','id,d,purpose,dt'),('用途影响','effect','id,d,purpose'),('复验并集','queue1','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
