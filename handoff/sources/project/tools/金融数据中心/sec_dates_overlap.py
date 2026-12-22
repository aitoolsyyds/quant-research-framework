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

from sec_unit_batch import REPORT as B,NAMES
from sec_notes_link import result,ROLL
from research_gp_clock import inputs
from key_clock_alignment import CAL
import csv,gzip
from datetime import timedelta
DEST=OUT/'原始受理与日期冲突'
REPORT=DEST/'日历及月末引用双向复核.json'
POLICY=dict(BASE,目标='核验原申报日期冲突会不会让未受理的报表看似已经可见，按历史真实观察引用区分风险。',
 范围='三十份批量附注与两套历史申报档案同一申报号、同一公司的交集。包括原来未引用的事件。四季中的九个月累计也按实际申报反查。',
 输入='逐申报时间与历史档案原行、截止日历及全部旧毛利资产月末键，受理分钟只与历史秒值对照。',
 判断规则='两版SEC申报日一致也不代表必然早于受理。若披露日后首个交易日收盘取值可能早于实际受理，单列。按冲突两侧计算月末可见差异并反查实际引用，保持当时未知。',
 业务边界='申报法定日期、实际受理、供应商到达、模型日历分开。日历比较未触发不证明完整历史可用。不得改写原始日期或自动修正时区。',
 输出='日期冲突及受理、日历假设差异、涉及的直接与累计依赖及原月末引用，未对应记录单列。',
 独立验收='对全部日期用系统日历逐项查前后交易日，独立按两侧日期开区间检验窗口相交。')
def init(db):
    q=db.execute;q("set timezone='UTC'")
    paths,_,pins=inputs()
    check(sha(B)=='160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe'
        and sha(ROLL)=='117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593','来源')
    pins[str(B)]=sha(B);pins[str(ROLL)]=sha(ROLL)
    for v,k in [('hist','申报原行'),('rawref','申报键')]:
        path=ROLL.parent/(k+'.parquet')
        check(sha(path)==read(ROLL)['files'][path.name],'原行');pins[str(path)]=sha(path)
        db.read_parquet(str(path)).create_view(v)
    files=[]
    for n in NAMES:
        r=result(n);p=r.parent/'时钟.parquet'
        check(sha(r)==read(B)['source'][str(r)] and sha(p)==read(r)['files'][p.name],'时钟')
        pins[str(p)]=sha(p);pins[str(r)]=sha(r);files.append(str(p))
    db.read_parquet(files).create_view('c')
    db.read_parquet(paths,hive_partitioning=False).create_view('trial')
    check(sha(CAL)=='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14','日历')
    pins[str(CAL)]=sha(CAL)
    q("""create temp table sessions as select session_date::date dt,"close"::timestamptz as closing
       from read_csv(?,all_varchar=true) order by dt""",[str(CAL)])
    return pins
def assess(db):
    q=db.execute
    def facts(sql):return [list(r) for r in q(sql).fetchall()]
    q("""create temp table conflict as with dates as (
      select c.adsh,c.company,c.form,c.day0,c.old0,c.new0,c.minute0,s.filed0::date original,t.filed0::date changed,
         strptime(c.filed,'%Y%m%d')::date note_day,c.state0,s.kind kind_a,t.kind kind_b
      from c join hist s on c.company=s.company and c.adsh=s.acc and s.batch='old'
        join hist t on c.company=t.company and c.adsh=t.acc and t.batch='new'
      where t.filed0::date<>note_day or s.filed0::date<>note_day or s.kind<>c.form or t.kind<>c.form)
      select d.*,a.closing model1,b.closing model2,
        z.closing day_close,old0>z.closing after_close,
        old0>model1 too_early,false eligible from dates d asof left join sessions a on d.original<a.dt
         asof left join sessions b on d.note_day<b.dt left join sessions z on d.original=z.dt""")
    check(facts("""select count(*),count(distinct adsh),countif(original=changed and old0=new0 and
         kind_a=form and kind_b=form and state0='HEADER' and note_day>original) from conflict""")==[[199,199,199]],'表头')
    with gzip.open(CAL,'rt') as f:days={r['session_date']:datetime.fromisoformat(r['close']) for r in csv.DictReader(f)}
    checks=q("select original,note_day,model1,model2 from conflict").fetchall()
    from bisect import bisect_right
    seq=sorted(days)
    for a,b,x,y in checks:
        check([days[seq[bisect_right(seq,str(z))]] for z in (a,b)]==[x,y],'交易日独立检查')
    q("""create temp table links as select c.*,r.idx,r.role0,r.security_id,r.reportperiod,r.filed old_fiscal_date,r.used_count
       from conflict c left join rawref r on c.adsh=r.acc and c.company=r.company""")
    q("""create temp table evidence as with g as (
        select r.adsh,r.idx,r.role0,r.security_id,t.observation_date,t.cutoff_utc::timestamptz cut,t.route,
        r.model1,r.model2,r.old0, r.idx in list_concat(t.annual_ordinals,t.quarter_ordinals) referenced,
        r.idx in if(t.route='ARY',t.annual_ordinals,t.quarter_ordinals) selected0
        from links r join trial t using(security_id))
      select *, (model1<cut)<>(model2<cut) crossing, old0>=cut received_late,false eligible from g""")
    check(not q("""select 1 from evidence where crossing<> (cut>least(model1,model2) and cut<=greatest(model1,model2))
         or received_late is null or eligible limit 1""").fetchall(),'月末两向')
    check(facts("select count(*),count(distinct adsh),count(distinct idx),countif(idx is null) from links")==[[230,199,204,26]],'依赖')
    return dict(quality=facts("""select count(*),countif(after_close),countif(day_close is null),
        countif(too_early),countif(day0>original),countif(model1<>model2) from conflict"""),
      days=facts("select original::varchar,note_day::varchar,count(*) from conflict group by 1,2 order by 1,2"),
      use=facts("""select crossing,count(*),count(distinct adsh),count(distinct idx),countif(referenced),countif(selected0),
        countif(received_late and referenced),countif(eligible) from evidence group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('日期冲突','conflict','adsh'),('原始引用','links','adsh,idx,role0'),('跨期影响','evidence','adsh,idx,role0,cut')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
