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
from research_separation_audit import EV,POST,HISTORY,open_archive,OLDEST,LATEST,archives,STOCKS,BRANCH
from research_separation_axis import inputs,CAL,csv,gzip,sources
from research_separation_replay import REPORT as RR,OUTCOMES
from research_separation_events import SNAP
from research_separation_label import LABEL
from research_unit_siblings import REPORT as SIB
DIGEST='15e5ac3041c6d0bee8cd3bcbc20cfc90e9ee3eec4816e7d6caad618332dd73bb'
from research_unit_zip import HEADER
from collections import defaultdict
DEST=OUT/'双编号两版原包'
REPORT=DEST/'拆分后双原包独立复核.json'
POLICY=dict(BASE,目标='分辨报价重合来自原包还是来自本地整合。核对所有事件的两个证券代码和两版字段。',
 范围='1422个完整事件段，配对1229个。最新版本逐行与标准化核对，旧包相同代码日期只作同键差异对照。',
 输入='两版D003 ZIP原件、分离事件区间及双编号、归档位置。',
 判断规则='原ZIP按来源代码、事件段和日期独立筛行，双向核对存在性、OHLC、原收盘、成交量与更新日期。两侧缺行与未找到对应编号分开。原代码变更不等于丢失。',
 业务边界='同一供应商的两版只能查本地映射和版本漂移。不得据此修改。历史合并、身份更换、无证据代码不作拼接。',
 容差='成交量逐字及24位十进制对照，字段按原始十进制精确比较。源行号从2开始，表头为1，流式全包CRC。',
 核验依据='原ZIP位置、内容摘要、实际全文件行数、原键对照和独立交易报送。',
 输出='逐日两版原件位置及字段差异，未配对与原始差异单列，不复制完整原行情。',
 独立验收='校验最新原包与标准化集合双向差集；旧包两侧精确同键与已有样本对照。')
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(SIB,DIGEST,[('永久编号','m'),('双编号行情','bars'),('原开盘回查','focus')])])
    hist=HISTORY/'stocks'/OLDEST/'版本.json'
    for p,h in [(hist,'53ce10a427539f98941c9e7b5b312612746d39dda33c39c605ca545850e199d7'),
                (SNAP,'de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df')]:
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name)
    span=defaultdict(list)
    for event,s,u,a,b in q('select event_line,ticker,uticker,start0,hi from m').fetchall():
        for unit,t in enumerate((s,u)):
            if t:span[t.encode()].append((a.encode(),b.encode(),event,bool(unit)))
    check(all(len(v)==1 or all(x[1]<=y[0] for x,y in zip(sorted(v),sorted(v)[1:])) for v in span.values()),'重叠')
    q("""create temp table tape(vtag varchar,line0 bigint,ev int,unit0 boolean,dt varchar,op decimal(32,14),h decimal(32,14),
        l decimal(32,14),c decimal(32,14),vtext varchar,v decimal(38,24),adj decimal(32,14),rawc decimal(32,14),upd varchar)""")
    q('create temp table counts(vtag varchar,rows0 bigint,hit0 bigint,bytes0 bigint)')
    def put(batch):
        if batch:q("insert into tape select "+','.join(['unnest(?)']*14),[list(x) for x in zip(*batch)])
        batch.clear()
    for ver,path,h in [('latest',Path(read(SNAP)['stocks']['path']).resolve(),LATEST),('prior',Path(read(hist)['path']).resolve(),OLDEST)]:
        check(path.is_relative_to(Path('/Volumes/量化研究数据')) and sha(path)==h,'原件')
        pins[str(path)]=h
        batch=[];matched=0
        with ZipFile(path) as z:
            member,=z.infolist()
            with z.open(member) as f:
                check(f.readline().decode().strip()==HEADER,'表头')
                for n,row in enumerate(f,2):
                    k=row.find(b',');s=row[:k]
                    if s not in span:continue
                    d=row[k+1:k+11]
                    for a,b,ev,side in span[s]:
                        if a<=d<b:
                            fields=row.rstrip(b'\r\n').decode().split(',')
                            check(len(fields)==10 and fields[1].encode()==d,'源行')
                            check(Decimal(fields[6]).as_tuple().exponent>=-24,'源精度')
                            batch.append((ver,n,ev,side,*fields[1:7],*fields[6:]));matched+=1
                            if len(batch)==25000:put(batch)
                put(batch);check(f.tell()==member.file_size,'截断')
                q('insert into counts values (?,?,?,?)',[ver,n-1,matched,f.tell()])
        print(ver,n-1,matched,flush=True)
    return pins

def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    check(facts('select count(*)=count(distinct(vtag,ev,dt,unit0)),count(*)=count(distinct(vtag,line0)) from tape')==[[True,True]],'原包键')
    q("""create temp table cmp as with t as (select * from tape where vtag='latest'),a as (select * from tape where vtag='prior')
       select coalesce(t.ev,a.ev) ev,coalesce(t.dt,a.dt) dt,coalesce(t.unit0,a.unit0) unit0,t.line0 new_line,a.line0 old_line,
       case when t.ev is null then 'PRIOR_KEY_ONLY' when a.ev is null then 'NEW_KEY_ONLY'
        when (t.op,t.h,t.l,t.c,t.rawc) is distinct from (a.op,a.h,a.l,a.c,a.rawc) then 'PRICE'
        when t.v is distinct from a.v then 'VOLUME' when t.adj is distinct from a.adj then 'ADJ'
        when t.upd is distinct from a.upd then 'UPDATE' else 'SAME' end diff0,
       a.op prior_o,a.rawc prior_c,a.v prior_v,t.adj adj,a.adj prior_adj,a.upd prior_update,
       (a.op,a.h,a.l,a.c,a.rawc)=(t.op,t.h,t.l,t.c,t.rawc) same_prices,t.v=a.v same_volume
       from t full join a using(ev,dt,unit0)""")
    check(not q("""with projected as (select event_line ev,dt,false unit0,o,h,l,c,vtext,v,raw0,updated from bars where o is not null
       union all select event_line,dt,true,uo,uh,ul,uc,uvtext,uv,uraw,uupdated from bars where uo is not null),
       actual as (select ev,dt,unit0,op,h,l,c,vtext,v,rawc,upd from tape where vtag='latest')
       (from projected except all from actual) union all (from actual except all from projected) limit 1""").fetchall(),'原件与标准化差异')
    q("""create temp table affected as select a.id,a.d,a.monthly,a.dt,a.bar_no,a.class0,a.old_pool,a.opens0,
        s.new_line,s.old_line,u.new_line unit_new,u.old_line unit_old,s.same_prices primary_prices,u.same_prices unit_prices,
        s.diff0 primary_diff,u.diff0 unit_diff,s.prior_o=u.prior_o prior_equal_open,s.prior_c=u.prior_c prior_equal_close,false eligible
        from focus a join bars b using(id,dt)
        join cmp s on b.event_line=s.ev and b.dt=s.dt and not s.unit0
        left join cmp u on b.event_line=u.ev and b.dt=u.dt and u.unit0""")
    check(facts('select count(*),countif(eligible) from affected')==[[46,0]],'原观察')
    return dict(counts=facts('from counts order by 1'),changes=facts('select unit0,diff0,count(*) from cmp group by 1,2 order by 1,2'),
       focus=facts("""select count(*),count(distinct(id,dt)),countif(primary_prices and unit_prices),
           countif(prior_equal_open and prior_equal_close) from affected where old_pool and opens0='UNIT'"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("双版位置","cmp","ev,dt,unit0"),("原包分母","counts","vtag"),("旧观察","affected","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
