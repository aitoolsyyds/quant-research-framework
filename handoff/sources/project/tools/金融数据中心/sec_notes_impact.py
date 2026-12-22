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

from sec_notes_link import result,SAMPLES,ROLL
from research_gp_clock import inputs
from research_same_day import inputs as windows
from sec_notes_partition import report
import sys
POLICY=dict(BASE,目标='判定两份历史申报归档的受理钟变化是否落在首批模型观察边界，保留不能关联申报的范围。',
 范围='选定附注分区内全部申报，日月窗口分开比对，再对真实毛利资产历史候选和备选双路径展开，全期132个月。',
 输入='两次受理记录、实际申报、原始依赖及实际可见时钟、月末观察、日月截止清单。',
 判断规则='按纽约受理日与原始UTC截止比较新旧两种值。以准确申报号与主体映射到输入，并保留第四季累计引用。对没有交易代码的申报仍反查全部月份。',
 输出='跨日月截止事件、时间漂移与关联状态、月度候选含原来未引用记录、跨截止且在可见范围的事件。',
 业务边界='模型可见时点只能检验历史实现的影响，不能证明真实到达。未映射不判定无风险，日线观察跨界不代表其引用财报。',
 独立验收='按时点拆分两版集合与区间方法对照，重新读取历史输入、财务可见时间、季度和年度索引。未更新原报或旧结果。')
def receipt(names):return OUT/('_'.join(sorted(names)))/'受理差异对月度引用的影响.json'
def init(db,names):
    check(names and len(names)==len(set(names)),'重复')
    pins=windows(db)
    paths,ref,more=inputs();pins.update(more)
    for key,v in [('时钟','c'),('同日关联','l')]:
        lst=[]
        for name in names:
            r=result(name);d=read(r);f=r.parent/(key+'.parquet')
            check(d['source'][str(report(name))]==sha(report(name)) and d['partition']==name and d['program']==sha(SCRIPT.with_name('sec_notes_link.py')) and sha(f)==d['files'][f.name],'时钟')
            pins[str(r)]=sha(r);pins[str(f)]=sha(f);lst.append(str(f))
        db.read_parquet(lst).create_view(v)
    f=ROLL.parent/'申报键.parquet'
    check(sha(ROLL)=='117bfd52cac22461c86826c7d21599b828aa66a286e069b9b25aa91b65651593' and sha(f)==read(ROLL)['files'][f.name],'申报键')
    pins[str(ROLL)]=sha(ROLL);pins[str(f)]=sha(f)
    db.read_parquet(str(f)).create_view('m')
    db.read_parquet(paths,hive_partitioning=False).create_view('trial')
    db.read_parquet(ref,hive_partitioning=False).create_view('raw0')
    return pins
def assess(db):
    q=db.execute
    def facts(sql):return [list(r) for r in q(sql).fetchall()]
    check(facts("select count(*),count(distinct observation_date) from trial")==[[346942,132]],'月度分母')
    check(not q('select 1 from c group by adsh having count(*)>1 limit 1').fetchall(),'跨包重复需核对')
    q("""create temp table changes as select c.*,coalesce(mm.keys0,0) keys0,coalesce(ll.n0,0) n0
       from c left join (select company,acc adsh,count(*) keys0 from m group by 1,2) mm using(company,adsh)
        left join (select adsh,count(*) n0 from l group by 1) ll using(adsh) where state0='CHANGED'""")
    q("""create temp table boundaries as select a.adsh,a.company,a.old0,a.new0,b.monthly,b.cut,false eligible
        from changes a join (select distinct monthly,cutoff_utc::timestamptz cut from panel) b
        on (a.old0<b.cut)<>(a.new0<b.cut)""")
    check(not q("""with alt as (select distinct adsh,monthly,cutoff_utc::timestamptz cut from changes, panel
        where cutoff_utc::timestamptz>least(old0,new0) and cutoff_utc::timestamptz<=greatest(old0,new0))
        select 1 from alt full join boundaries using(adsh,monthly,cut) where alt.cut is null or boundaries.cut is null limit 1""").fetchall(),'日月边界')
    q("""create temp table exposure as select a.adsh,a.company,a.old0,a.new0,m.idx,m.role0,m.clock0,m.security_id,
        f.ticker,f.modeled_utc,t.observation_date,t.cutoff_utc,t.reason,t.route,t.numerical_state,
        t.cutoff_utc::timestamptz cut,(a.old0<cut)<>(a.new0<cut) straddle,
        f.modeled_utc::timestamptz<cut visible0,m.idx in list_concat(t.annual_ordinals,t.quarter_ordinals) referenced,
        m.idx in if(t.route='ARY',t.annual_ordinals,t.quarter_ordinals) selected0,false eligible
        from changes a join m on m.company=a.company and m.acc=a.adsh
        join raw0 f on f.ordinal=m.idx and f.security_id=m.security_id
        join trial t on t.security_id=m.security_id""")
    check(not q("""select 1 from exposure e where (straddle and not exists
        (select 1 from boundaries b where b.adsh=e.adsh and b.monthly and b.cut=e.cut)) or eligible limit 1""").fetchall(),'月度覆盖')
    return dict(events=facts('select count(*),countif(crossed),countif(keys0>0),sum(keys0),countif(n0>0),countif(crossed and n0>0) from changes'),
       edges=facts('select monthly,count(*),count(distinct adsh),count(distinct cut) from boundaries group by 1 order by 1'),
       model=facts("""select straddle,count(*),count(distinct adsh),count(distinct idx),count(distinct (security_id,cut)),
           countif(visible0),countif(visible0 is null),countif(referenced),countif(selected0) from exposure group by 1 order by 1"""))
def run(names):
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    dest=receipt(names)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db,names);stats=assess(db)
        files=persist(db,Path(tmp),[('事件','changes','adsh'),('边界','boundaries','adsh,monthly,cut'),('月度传导','exposure','adsh,idx,role0,cut')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           partitions=sorted(names),policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not dest.exists():
            save_new(Path(tmp)/dest.name,doc);Path(tmp).rename(dest.parent)
        check(read(dest)==doc and all(sha(dest.parent/k)==h for k,h in files.items()),'回读')
        print(dest,sha(dest),stats,flush=True)
if __name__=='__main__':
    with external_output_lock(M/'附注时钟复核.lock'):run(sys.argv[1:] or SAMPLES)
