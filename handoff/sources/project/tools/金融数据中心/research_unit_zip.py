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
from research_unit_quotes import REPORT as QUOTES,HISTORY,LATEST,OLDEST,sources
from governance import SNAP
from collections import defaultdict
from io import TextIOWrapper
import csv
DEST=OUT/'逐日原行情双包追溯'
REPORT=DEST/'两个原始ZIP行号独立复验.json'
POLICY=dict(BASE,目标='从两次供应商日线原包逐行寻找切换前、当日及控制组记录。检查分区层与回放层是否改动了成交和价格。',
 范围='独立读取两版全量股票行情ZIP。逐字段核对所涉1173个日期键，不对未核对字段作通过推断。',
 输入='冻结双包摘要，供应商当版股票代码，交易日期，已核对的版本差异和股类转换证据。',
 判断规则='原件代码和日期精确匹配，重复即停，记录原件一基行位。直接核对两版的未复权收盘、成交量以及新版调整后收盘和更新日。核对全部价格和成交对比的变化位。',
 核验依据='双包完整流解压及CRC，源文件行、原始头、字节摘要；原字段用字符串原样回读。',
 容差='同版本逐字段无容差；不认股票代码跨期连接，原件不改。',
 输出='每个日期两版是否有原行、完整报价、回放一致性及零量冲突分层。',
 业务边界='原件一致只排除这些行在所核字段的本次转写错误。不能说明上游口径相同、首日成交、时点可用或允许覆盖。',
 独立验收='与基于差分回放的结果双向对比，另查同日原价沿用、交易所和合法独立来源。旧版缺行保留。')
HEADER='ticker,date,open,high,low,close,volume,closeadj,closeunadj,lastupdated'
def init(db):
    pins={}
    sources(db,pins,[(QUOTES,'d2a2b9cfd65c78350fdfc65d9edbe64d282cc7a431d3e0b6d5f46876e774b9a4',[('两版日线','c')])])
    hist=HISTORY/'stocks'/OLDEST/'版本.json'
    paths=[Path(read(hist)['path']).resolve(),Path(read(SNAP)['stocks']['path']).resolve()]
    wanted={(s+','+dt+',').encode() for s,dt in db.execute('select distinct ticker,dt from c').fetchall()}
    check(len(wanted)==db.execute('select count(*) from c').fetchall()[0][0]==1173,'唯一日线')
    for p in (hist,SNAP):pins[str(p)]=sha(p)
    rec=[]
    for path,h,version in zip(paths,[OLDEST,LATEST],['old','new']):
        check(path.is_relative_to(Path('/Volumes/量化研究数据')) and sha(path)==h,'原件')
        pins[str(path)]=h;seen=set()
        with ZipFile(path) as z:
            member,=z.infolist()
            with z.open(member) as f:
                check(f.readline().strip().decode()==HEADER,'字段顺序')
                for n,row in enumerate(f,2):
                    end=row.find(b',')+12
                    if row[:end] not in wanted:continue
                    fields=next(csv.reader([row.decode().strip()],strict=True))
                    check(len(fields)==10 and row[:end] not in seen and (','.join(fields[:2])+',').encode()==row[:end],'源行')
                    seen.add(row[:end]);rec.append((version,n,*fields))
                check(f.tell()==member.file_size,'完整解压')
        print(version,n-1,len(seen),flush=True)
    db.execute("""create temp table tape as select unnest(?) vintage,unnest(?) line0,unnest(?) ticker,unnest(?) dt,unnest(?) o,unnest(?) h,unnest(?) l,
         unnest(?) close0,unnest(?) vol0,unnest(?) adj0,unnest(?) raw0,unnest(?) upd0""",[list(x) for x in zip(*rec)])
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create temp table rawcheck as select c.*,a.line0 old_line,z.line0 new_line,a.adj0 old_adjusted,
      (a.raw0,a.vol0,z.raw0,z.vol0,z.adj0,z.upd0) is not distinct from (c.old_close,c.old_vol,c.rawclose,c.vol,c.adjclose,c.upd) replay_ok,
      (a.raw0,a.vol0,a.adj0) is distinct from (z.raw0,z.vol0,z.adj0) raw_changed,
      case when zero_conflict and c.share0=c.historical_code then 'SAME_SYMBOL'
           when zero_conflict then 'CLASS_DIFFERENCE' else 'NOT_FLAGGED' end basis0
      from c left join tape a on (a.vintage,a.ticker,a.dt)=('old',c.ticker,c.dt)
      left join tape z on (z.vintage,z.ticker,z.dt)=('new',c.ticker,c.dt)""")
    check(facts("select count(*),countif(not replay_ok),countif(changed is distinct from raw_changed),countif(eligible) from rawcheck")==[[1173,0,0,0]],'回放不一致')
    return dict(coverage=facts("select count(*),count(old_line),count(new_line),countif(raw_changed),countif(replay_ok) from rawcheck"),
       conflicts=facts("select basis0,count(*) from rawcheck group by all order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('原行情','tape','ticker,dt,vintage'),('回放核对','rawcheck','id,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
