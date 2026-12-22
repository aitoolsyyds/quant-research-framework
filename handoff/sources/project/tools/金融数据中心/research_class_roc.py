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
from research_unknown_check import REPORT as AUDIT,WIN,SRC,sources
from research_unit_reports import REPORT as BOUND
from research_unit_quotes import LEDGER,BRANCH
from collections import defaultdict
DEST=OUT/'切换日前后两端独立行情'
REPORT=DEST/'ROC输入类别核对.json'
POLICY=dict(BASE,目标='从三日同日双报价线索扩查全部旧ROC10未知资格窗口，核对两端是否使用相同证券类别。',
 范围='全部7937条受影响试算，含未得数记录及无标准代码组合的记录。',
 输入='原始成交价格位置、两种日期代码、独立未调整日线、历史区间和股类线索。',
 判断规则='按实际历史代码分列未调整收盘，比较原始文件的closeunadj。只在已知区间匹配。单位代码和股价同价无法归属。另记报价当日有无对侧证据。',
 业务边界='同价不证明同证券，缺行情不证明未交易。不得覆盖、排除或重算因子。仅保留异常方向及下一步依据。',
 容差='原报价和独立日线的未调整收盘按十进制相等。原始成交量口径不同，不直接比较。',
 输出='独立行情原行，两端证据，同类与跨类复查分组，保留不明与无值行。',
 独立验收='原始试算按行号日期再读回原文件。独立行情从下载清单重读，另按时间重建两端，检查所有优先线索。')
def init(db):
    q=db.execute;pins={}
    sources(db,pins,[(AUDIT,'3ae737e8051a5eda6e49359e9d6beb387ce004458f951fcc5a33e037cd63a650',[('交集分层','risk'),('股类核查','leads')]),
     (WIN,'a777699527390bcd6e244a7f4d8289f525fd5329f9a7bad257a385d42a5d50f6',[('价格引用','pts')]),
     (BOUND,'7c81623a7234d12c1c812ab12d43a3d8913a0a9ef1ccb23a723452710d5b1d43',[('全部边界','bound0')])])
    ref=read(WIN)['source']
    def pin(p,h=None):
        pins[str(p)]=sha(p);check(pins[str(p)]==(h or ref[str(p)]),p.name);return p
    docs=read(pin(SRC/'范围.json'))['files'].values()
    files=[str(pin(Path(x['output']['path']))) for x in docs if x['lane']=='price188']
    db.read_parquet(files,hive_partitioning=False).create_view('roc')
    idx=pin(O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json')
    info=read(pin(Path(read(idx)['price']['path'])))
    p=pin(Path(info['source']['path']))
    db.read_parquet([str(pin(Path(z['path']))) for z in info['partitions']],hive_partitioning=False).create_view('buckets')
    q("""create temp table legs as with pairs as (
        select distinct t.id,t.d,b.share0,b.unit0,b.lo,b.start0,b.hi,b.ticker expected
          from pts t left join bound0 b on t.id=b.id and t.dt=b.dt and t.sym=b.unit0 where t.purpose='ROC10')
        select x.*,r.valued,r.known0,r.tier,unnest(['lag','current']) side0,
          unnest([a.lag_day,a.observation_date]) dt,unnest([a.lag_source_row_id,a.current_source_row_id]) pos,
          unnest([a.lag_close,a.current_close]) val0 from pairs x join roc a on a.security_id='SHARADAR:'||x.id and x.d=a.observation_date
          join risk r on r.id=x.id and r.d=x.d and r.purpose='ROC10'""")
    q("""create temp table old0 as select file_row_number pos,ticker,date::varchar dt,close,closeunadj raw0,volume vol
       from read_parquet(?,file_row_number=true) semi join legs l on file_row_number=l.pos""",[str(p)])
    pin(LEDGER,'06ee711db31fe0a994f56f97667ec43d742f1f45dbbcc95875a9566c0ce86f2a')
    want=defaultdict(set)
    for sym,d in q('select unnest([share0,unit0]),dt from legs where dt>=lo and dt<hi').fetchall():want[sym].add(d)
    known={}
    with LEDGER.open() as f:
        for line in f:
            z=json.loads(line)
            if z['symbol'] in want and z['adjustment_mode']=='raw':known[z['symbol']]=z
    rec=[]
    for sym,ds in sorted(want.items()):
        p=BRANCH/'raw/kibot/raw'/(sym+'.csv');hits={}
        if sym in known:
            z=known[sym]
            check(z['status']=='downloaded' and Path(z['path']).resolve()==p.resolve(),'独立行情')
            pin(p,z['sha256'])
            with p.open() as f:
                for j,line in enumerate(f,1):
                    day,a,h,l,c,v=line.strip().split(',');dt=day[6:]+'-'+day[:2]+'-'+day[3:5]
                    if dt not in ds:continue
                    check(dt not in hits and datetime.strptime(day,'%m/%d/%Y').date().isoformat()==dt,'独立交易日')
                    hits[dt]=(j,c,v)
        else:check(not p.exists(),'无摘要')
        for d in ds:rec.append((sym,d,sym in known,*hits.get(d,(None,None,None))))
    q("""create temp table kb as select unnest(?) sym,unnest(?) dt,unnest(?) available,unnest(?) line0,
      unnest(?) price0,unnest(?) vol0""",[list(x) for x in zip(*rec)])
    q("""create temp table buckets0 as select permaticker id,date::varchar dt,ticker oldsym,source_row_id pos
         from buckets semi join legs on legs.pos=source_row_id""")
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table detail as with px as (
      select l.*,bb.oldsym,bb.id bid,bb.dt bucket_dt,o.ticker,o.dt orig,o.close,o.raw0,o.vol,s.line0 share_line,s.price0 share_close,
       u.line0 unit_line,u.price0 unit_close,
       o.raw0::decimal(30,12)=s.price0::decimal(30,12) ms,o.raw0::decimal(30,12)=u.price0::decimal(30,12) mu
       from legs l left join old0 o using(pos) left join buckets0 bb using(pos)
       left join kb s on s.sym=l.share0 and s.dt=l.dt and l.dt>=l.lo and l.dt<l.hi
       left join kb u on u.sym=l.unit0 and u.dt=l.dt and l.dt>=l.lo and l.dt<l.hi)
      select *,case when pos is null or raw0 is null then 'NO_PRICE'
       when ticker<>expected then 'MASTER_CHANGE' when lo is null or dt<lo or dt>=hi then 'NO_MAP'
       when ms and mu then 'SAME'
       when ms then 'SHARE' when mu then 'UNIT'
       when share_line is null and unit_line is null then 'NO_REFERENCE'
       else 'DIFFERENT' end hint,false eligible from px""")
    check(facts("""select count(*),count(distinct(id,d,side0)),countif(pos is not null and (orig is distinct from dt
        or close is distinct from val0 or ticker is distinct from oldsym or bid is distinct from id or bucket_dt is distinct from dt)) from detail""")==[[15874,15874,0]],'源行')
    q("""create temp table pairs as select a.id,a.d,a.share0,a.unit0,a.start0,a.dt lagday,a.hint before0,b.hint after0,
       a.valued,a.known0,a.tier,a.share_line is not null and a.unit_line is not null dual_lag,
       b.share_line is not null and b.unit_line is not null dual_current,
       case when not a.valued then 'NO_VALUE' when a.hint='UNIT' and b.hint='SHARE' then 'UNIT_TO_SHARE'
         when a.hint='SHARE' and b.hint='UNIT' then 'SHARE_TO_UNIT'
         when a.hint='UNIT' and b.hint='UNIT' then 'BOTH_UNIT'
         when a.hint='SHARE' and b.hint='SHARE' then 'BOTH_SHARE' else 'UNRESOLVED' end kind,false eligible
       from detail a join detail b using(id,d) where a.side0='lag' and b.side0='current'""")
    check(facts("select count(*),count(distinct(id,d)),countif(valued),countif(tier='CLASS_PRICE') from pairs")==[[7937,7937,7889,5]],'分母')
    check(facts("""select count(*),countif(hint='UNIT' and raw0=l.rawclose and share_close::double=l.kb_close)
        from leads l join detail t using(id,d,dt) where l.purpose='ROC10'""")==[[5,5]],'首查')
    return dict(changes=facts("select id,ticker,expected,count(*) from detail where ticker<>expected group by all order by 1,2,3"),tiers=facts("""select kind,count(*),count(distinct id),countif(dual_lag and dual_current),countif(known0)
       from pairs group by all order by 1"""),focus=facts("select share0,d,before0,after0 from pairs where tier='CLASS_PRICE' order by share0,d"),
       coverage=facts("select count(*),countif(available),count(line0) from kb"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原行','kb','sym,dt'),('两端','detail','id,d,side0'),('分组','pairs','id,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
