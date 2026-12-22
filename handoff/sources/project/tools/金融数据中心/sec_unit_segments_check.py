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
from sec_unit_segments import REPORT as PRIOR,CAL,SLAC,B,CHAIN,WIN,REVIEW
from research_unit_chain import RAW
from research_delivery_check import raw
from research_span import SRC
from collections import Counter
from datetime import timedelta
import gzip,csv
DEST=OUT/'按批次回查证券类型'
REPORT=DEST/'原始输入与单位调整复核.json'
POLICY=dict(BASE,目标='独立验证三种单位的历史范围更正，识别全部已出现单位标题的剩余区间和每段影响。',
 范围='全部528个输入范围与30包股类异常的108段。以实际时钟和原件重建三段观察及用途。其他区间不直接改值。',
 输入='原始主档、季度定宽文件、SEC原件、真实交易日、资格和复验清单、原模型键。',
 判断规则='按原观察和交易日计算决策日，重建实际用途键。对照申报、有效时段、实际输入。保留标签、普通股、单位和同码冲突的独立识别。',
 业务边界='候选资格更正和原版读回分开。混合股类、单日与缺少独立证据的区间不按代码自动外推。',
 输出='每段实际输入风险和旧提示分布、剩余样本、单独控制组与复验差集。',
 独立验收='从每批原文件出发做双向差集，对比旧资格及旧用途队列完整恢复。核对同一主体普通股、同一编号先前代码和同一日期重叠影响。')
def init(db):
    pins={}
    def add(p,h):
        check(sha(p)==h,'来源 '+p.name)
        pins[str(p)]=h
    for f,h,items in [(PRIOR,'ed5db427abdbb60b4edfd2ffe2b22ce45781d2b593b594b55db633eb7809105a',
       [('三段更正','change0'),('季度对应','quarter0'),('日历报价','quotes'),('复验并集','pending'),('资格调整并集','adj'),('实际依赖','delta0'),('受影响横截面','impact')]),
       (SLAC,'6460c1b9fe98b29c9f76f522d1b43d5666d743e2c2dbddeb5b2b67b600fc51b6',[('资格调整并集','before0'),('复验并集','before_usg')]),
       (B,'160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe',[('证据跨度','spans'),('精确用途','tasks')]),
       (WIN,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',[('用途影响','earlier')]),
       (CHAIN,'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75',[]),
       (REVIEW,'3f1bf5019c9e5a84807b1338ca1f0f350e857cef150af2f6789724c6828c53cc',[])]:
        add(f,h)
        for n,v in items:
            p=f.parent/(n+'.parquet');add(p,read(f)['files'][p.name]);db.read_parquet(str(p)).create_view(v)
    for k,h in read(PRIOR)['source'].items():
        if k.endswith(('tickers.zip','htm','.xml')):add(Path(k),h)
    add(CAL,read(PRIOR)['source'][str(CAL)])
    with gzip.open(CAL,'rt') as f:ds=[(r['session_date'],(datetime.fromisoformat(r['close'])+timedelta(seconds=1)).isoformat()) for r in csv.DictReader(f)]
    check(ds==sorted(set(ds)),'交易日')
    q=db.execute
    q("""create temp table sessions as select d,utc,lead(d) over(order by d) nxt from (select unnest(?) d,unnest(?) utc)""",list(map(list,zip(*ds))))
    f=SRC/'范围.json';add(f,'23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e')
    q("create temp table original(id int,d varchar,asof_day varchar,purpose varchar,cutoff_utc varchar,source_id varchar,formula_version varchar)")
    items=read(f)['files']
    check(len(items)==528,'分母')
    for lane,purpose,src,monthly in [('fiscal','GP_AT','JKP153:gp_at',True),('month56','MOM12_1','JKP153:ret_12_1',True),
            ('price77','NATR14','TALIB::NATR',False),('price188','ROC10','TALIB::ROC',False)]:
        paths=[]
        for v in items.values():
            if v['lane']!=lane:continue
            info=v['scope'];p=Path(info['path']);add(p,info['sha256']);paths.append(str(p))
        check(len(set(paths))==132,'月份')
        q("""insert into original select cast(split_part(security_id,':',2) as int),observation_date,
           if(?,observation_date,c.nxt),?,cutoff_utc,source_id,formula_version
           from read_parquet(?,hive_partitioning=false) left join sessions c on observation_date=c.d
           where source_id=? and security_id in (select 'SHARADAR:'||id::varchar from spans union select 'SHARADAR:631099')""",
           [monthly,purpose,paths,src])
    check(not q("""select 1 from original o left join sessions s on s.d=o.asof_day where s.utc is null
       or s.utc is distinct from o.cutoff_utc or (o.purpose in ('GP_AT','MOM12_1') and left(o.d,7)=left(s.nxt,7)) limit 1""").fetchall(),'独立截止')
    source=read(CHAIN)['source']
    keys={int(r['permaticker']):(i,r['cusips'].split()) for i,r in enumerate(raw('tickers'),2) if r['table']=='stocks'}
    n=Counter()
    for i,period,line,rn,slot in q("select id,period,line_no,source_line,slot from quarter0 where aligned order by period,id").fetchall():
        p=RAW/(period+'.txt');add(p,source[str(p)])
        r=p.read_bytes().decode('ascii').splitlines()[line-1]
        check(rn==keys[i][0] and keys[i][1][slot-1]==r[:9] and 'UNIT' in r[40:67] and r[67:70]!='*D*','独立类别')
        n[i]+=1
    check(n=={634191:16,638506:11,638799:10},'季度定位')
    return pins

def assess(db):
    q=db.execute
    def facts(s):return [list(x) for x in q(s).fetchall()]
    def same(a,b):
        for l,r in [(a,b),(b,a)]:
            check(not q(f"({l}) except all ({r}) limit 1").fetchall(),'双向差集 '+l)
    q("""create temp table expected as select * from original where
       (id=634191 and asof_day>='2021-03-18') or (id=638506 and asof_day between '2022-04-26' and '2025-05-02')
       or (id=638799 and asof_day between '2022-06-16' and '2025-05-02')""")
    k='id,d,asof_day,purpose,cutoff_utc'
    same('select '+k+' from expected','select '+k+' from delta0')
    same('select distinct id,d,asof_day,cutoff_utc from expected','select id,d,asof_day,cutoff_utc from change0')
    same("select * from adj where id not in (634191,638506,638799)","select * from before0")
    same("select * from pending where stage0 not in ('PCTTU','AIMAU','AIMBU')","select * from before_usg")
    same("select id,d,asof_day,purpose from expected","select id,d,asof_day,purpose from pending where stage0 in ('PCTTU','AIMAU','AIMBU')")
    same("""select id,d,asof_day,if(purpose in ('NATR14','ROC10'),'day','month') from expected group by all""",
      """select id,observation,decision,clock from adj where id in (634191,638506,638799) and not use_allowed and restriction='EXCLUDE_UNIT_ONLY'""")
    check(facts("""select count(*),count(distinct(id,d,purpose)),countif(id=631099),countif(id=634191 and asof_day<'2021-03-18')
      from original where id in (634191,638506,638799,631099)""")==[[8832,8832,2872,346]],'普通股和前身')
    check(facts("select count(*),min(d),max(d) from quotes where not row_found and sym='AIMBU'")==[[8,'2022-06-16','2022-06-28']],'缺口')
    same("""select d,asof_day,count(distinct id) from expected group by all""",
      "select d,asof_day,affected from impact")
    q("""create temp table scope0 as select o.*,s.sym0,s.lo,s.hi,s.review0,s.unmarked,s.first0,s.last0,s.nq,
       p.id is not null in_queue,e.admission is true prev_role,e.admission is false prev_window,t.delta,
       case when p.id is not null then 'PRIOR_QUEUE' when e.admission is true then 'CLASS_ALERT'
         when s.review0='MIXED' then 'MIXED_CHECK' when s.review0='SINGLE_DATE' then 'SINGLE_CHECK'
         when s.review0='NEEDS_SECOND_SOURCE' then 'EVIDENCE_CHECK' else 'DATE_CHECK' end route0,false eligible
       from original o join (select * exclude(id),id as span_id from spans) s on o.id=s.span_id and o.asof_day>=s.lo and o.asof_day<s.hi
       left join pending p using(id,d,asof_day,purpose) left join earlier e using(id,d,asof_day,purpose,cutoff_utc)
       left join tasks t using(id,d,asof_day,purpose,cutoff_utc)""")
    check(not q("select 1 from scope0 group by id,d,purpose having count(*)>1 limit 1").fetchall(),'重叠')
    q("""create temp table spans0 as select id,sym0,lo,hi,review0,route0,nq,count(*) exposures,countif(prev_window) prior_window,
       countif(delta is not null) on_filing,countif(purpose='GP_AT') monthly_gp,min(asof_day) first_used,max(asof_day) last_used,
       countif(asof_day<first0::varchar or asof_day>last0::varchar) outside_days,false eligible from scope0 group by all""")
    q("""create temp table rest as select * from scope0 where not in_queue and not prev_role""")
    check(facts("""select count(distinct id),countif(delta='NEW_MARK'),countif(delta='WINDOW_ONLY') from rest""")==[[22,285,93]],'待复核')
    same("select id,d,asof_day,purpose,cutoff_utc from tasks","select id,d,asof_day,purpose,cutoff_utc from scope0 where delta is not null")
    return dict(controls=facts("select id,count(*),countif(asof_day<'2021-03-18') from original where id in (631099,634191,638506,638799) group by 1 order by 1"),
        totals=facts("select count(*),count(distinct (id,lo,hi)),count(distinct id),countif(in_queue),countif(prev_role),countif(eligible) from scope0"),
        residual=facts("select route0,count(distinct id),count(*),count(delta),countif(prev_window) from rest group by 1 order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('三段原始键','expected','id,d,purpose'),('全段复核','spans0','id,lo,hi,route0'),('剩余风险','rest','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
