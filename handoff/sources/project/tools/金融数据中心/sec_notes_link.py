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

from sec_notes_partition import report,SAMPLES,binding
from issuer_period_roll import REPORT as ROLL
from research_same_day import inputs
from collections import defaultdict
from datetime import timedelta
from zoneinfo import ZoneInfo
import sys
POLICY=dict(BASE,目标='核验证券登记信息在对应原件中的组合及对五类用途历史身份和截止时点的参考价值。',
 范围='仅限明确列出的SEC附注分区。对全包原始表重读，时间对账以已有两版SEC历史受理清单为界，证券关联仅限受理当日观察。',
 输入='带行号的原始申报和证券上下文、两版历史申报原行、首批日月观察与历史代码区间，不填补历史身份。',
 判断规则='独立逐行重组代码、交易所和证券标题。按申报号、主体、表单和申报日核对受理时间。纽约分钟比较须容许前30秒到后29秒，原始时间不做修改。',
 业务边界='同源文件仅交叉印证格式。十位主体和代码双匹配仍需排查会计前身、交易状态、共同登记与股份类别。严禁将某次披露扩至整个区间，受理不代表到达。',
 输出='逐件时钟、同日代码关联、核对总量。冻结历史档案间跨越研究截止的记录单列，未知不推断。',
 独立验收='Python按原始行独立还原三项组合及行号，zoneinfo独立检查分钟、夏令时和时点差异，DuckDB做同日关联并核对分母。')
def result(name):return OUT/name/'时钟与证券关联.json'
def audit(db,src):
    q=db.execute
    with ZipFile(src) as z:
        with z.open('sub.tsv') as stream:
            cols=stream.readline().decode('utf-8-sig').strip().split('\t')
            raw={}
            for i,line in enumerate(stream,2):
                obj=dict(zip(cols,line.decode().rstrip('\r\n').split('\t'),strict=True))
                raw[obj['adsh']]=(i,obj)
        check(len(raw)==i-1==q("select count(*) from si").fetchall()[0][0],'申报数')
        for row in q("select adsh,line0,cik,accepted,form,filed,company from si").fetchall():
            adsh,i,c,t,kind,fd,co=row
            j,obj=raw[adsh]
            check((i,c,t,kind,fd,co)==(j,obj['cik'],obj['accepted'],obj['form'],obj['filed'],obj['cik'].zfill(10)),'申报字段')
        with z.open('txt.tsv') as stream:
            cols=stream.readline().decode('utf-8-sig').strip().split('\t')
            lines=defaultdict(list)
            for j,line in enumerate(stream,2):
                if not re.match(rb'^[^\t]+\t(TradingSymbol|Security12bTitle|SecurityExchangeName|NoTradingSymbolFlag)\t',line):continue
                obj=dict(zip(cols,line.decode().rstrip('\r\n').split('\t'),strict=True))
                key=tuple(obj[k] for k in 'adsh version ddate qtrs dimh dimn coreg context'.split())
                lines[key].append((j,obj['tag'],obj['value'],obj['iprx']))
        good=0
        for row in q("select adsh,version,ddate,qtrs,dimh,dimn,coreg,context,refs,sym0,title0,venue0,status0 from sc").fetchall():
            key=row[:8];records=lines.pop(key)
            sub=raw[key[0]][1]
            check(row[8]==[x[0] for x in records],'行号')
            valid=(key[1].startswith('dei/') and key[6]=='' and key[7].strip()!='' and sub['nciks']=='1'
                and sub['aciks']=='' and len(records)==3 and all(ip=='0' and val.strip(' ')!='' for _,_,val,ip in records)
                and {r[1] for r in records}=={'TradingSymbol','Security12bTitle','SecurityExchangeName'})
            check(valid==(row[-1]=='TRIPLE'),'组合判断')
            if valid:
                d={x[1]:x[2] for x in records}
                check(row[9:12]==(d['TradingSymbol'],d['Security12bTitle'],d['SecurityExchangeName']),'原文')
                good+=1
        check(not lines,'缺组合')
    return good
def init(db,name):
    db.execute("set timezone='UTC'")
    pins=inputs(db)
    src,pin=binding(name);r=report(name);d=read(r)
    check(pin==d['source'] and d['partition']==name and not d['eligible'] and
        d['program']==sha(Path(__file__).with_name('sec_notes_partition.py')),'源绑定')
    check(sha(ROLL)=='117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593','双版本')
    pins.update(pin);pins[str(r)]=sha(r);pins[str(ROLL)]=sha(ROLL)
    for v,k,f in [('si','申报',r),('sc','证券上下文',r),('h','申报原行',ROLL)]:
        path=f.parent/(k+'.parquet')
        check(sha(path)==read(f)['files'][path.name],'输入核对')
        pins[str(path)]=sha(path)
        db.read_parquet(str(path)).create_view(v)
    return pins,src
def assess(db,src):
    q=db.execute
    triples=audit(db,src)
    def facts(sql):return [list(r) for r in q(sql).fetchall()]
    q("""create temp table stamps as select s.adsh,s.company,s.form,s.filed,s.accepted,s.cik_status,s.triples,
        accepted::date day0,accepted::timestamp at time zone 'America/New_York' minute0,
        a.received0 raw_a,b.received0 raw_b,a.received0::timestamptz old0,b.received0::timestamptz new0,
        a.kind=s.form and a.filed0::date=strptime(s.filed,'%Y%m%d')::date match_a,
        b.kind=s.form and b.filed0::date=strptime(s.filed,'%Y%m%d')::date match_b,
        epoch(old0-minute0) sec_a,epoch(new0-minute0) sec_b from si s
        left join h a on a.acc=s.adsh and s.company=a.company and a.batch='old'
        left join h b on b.acc=s.adsh and s.company=b.company and b.batch='new'""")
    q("""create temp table clocks as with cutoff as (
        select asof_day::date day0,min(cutoff_utc::timestamptz) first0,max(cutoff_utc::timestamptz) last0
        from panel group by 1)
        select *,case when old0 is null or new0 is null then 'NOT_PAIRED'
          when not match_a or not match_b then 'HEADER'
          when old0<>new0 then 'CHANGED'
          when sec_a>=-30 and sec_a<30 then 'BOTH_ROUND' else 'REVIEW' end state0,
          (old0<first0)<>(new0<first0) crossed,
          minute0-interval 30 second < first0 and minute0+interval 30 second > first0 near0,
          false eligible from stamps left join cutoff using(day0)""")
    check(not q('select 1 from clocks where first0<>last0 or eligible limit 1').fetchall(),'日内多时点')
    check(q('select count(*),count(distinct adsh),sum(triples) from clocks').fetchall()==
          [(q('select count(*) from si').fetchall()[0][0],q('select count(*) from si').fetchall()[0][0],triples)],'分母')
    tz=ZoneInfo('America/New_York')
    for t,a,b,da,db0,cut,diff in q('select accepted,raw_a,raw_b,sec_a,sec_b,first0,crossed from clocks where raw_a is not null or raw_b is not null').fetchall():
        stamp=datetime.fromisoformat(t).replace(tzinfo=tz)
        def ts(x):return datetime.fromisoformat(x.replace('Z','+00:00'))
        if a:check((ts(a)-stamp).total_seconds()==da,'旧时钟')
        if b:check((ts(b)-stamp).total_seconds()==db0,'新时钟')
        if a and b and cut:check(((ts(a)<cut)!=(ts(b)<cut))==diff,'时点')
    q("""create temp table days as select p.id,p.d,p.monthly,p.asof_day::date day0,p.cutoff_utc,
          i.sym,m.cik as hint_cik,m.venue last_venue,m.issuers,m.classes
          from panel p join intervals i on i.id=p.id and i.lo<=p.asof_day and p.asof_day<i.hi
          join master m on m.permaticker=p.id::varchar and m.price_role='stocks'
          where p.asof_day::date in (select day0 from clocks)""")
    q("""create temp table links as select c.adsh,c.company,c.cik_status,c.form,c.accepted,c.day0,
         c.state0,c.crossed,c.near0,s.refs,s.context,s.status0,s.sym0,s.venue0,s.title0,
         d.* exclude(day0),case when d.hint_cik is null or c.cik_status<>'AGREE' or d.issuers<>1 then 'UNRESOLVED'
            when d.hint_cik<>c.company then 'ISSUER_MISMATCH'
            when s.status0='TRIPLE' then 'JOINT_HINT'
            when s.status0='SYMBOL_ONLY' then 'INCOMPLETE' else 'REVIEW' end evidence,false eligible
         from clocks c join sc s using(adsh) join days d on d.day0=c.day0 and d.sym=s.sym0
         where s.n_sym=1 and not s.variants""")
    check(not q("""select 1 from links group by adsh,refs,id,d,monthly having count(*)>1 limit 1""").fetchall(),'重复')
    return dict(triples=triples,clock=facts("""select state0,count(*),countif(sec_a>=-30 and sec_a<30),
        countif(sec_b>=-30 and sec_b<30),countif(crossed),countif(near0) from clocks group by 1 order by 1"""),
        coverage=facts("""select count(*),count(distinct (id,d,monthly)),count(distinct adsh),countif(crossed),
        count(distinct adsh) filter(evidence='JOINT_HINT' and venue0='NASDAQ') from links"""),
        link=facts("""select evidence,count(*),count(distinct adsh),count(distinct id),countif(crossed),
        countif(near0) from links group by 1 order by 1"""))
def run(name):
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    dest=result(name)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,src=init(db,name);stats=assess(db,src)
        files=persist(db,Path(tmp),[('时钟','clocks','adsh'),('同日关联','links','adsh,refs,id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           partition=name,policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not dest.exists():
            save_new(Path(tmp)/dest.name,doc);Path(tmp).rename(dest.parent)
        check(read(dest)==doc and all(sha(dest.parent/k)==h for k,h in files.items()),'回读')
        print(name,sha(dest),stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'附注时钟复核.lock'):
        for name in sys.argv[1:] or SAMPLES:run(name)
