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
from sec_unit_batch import receipt,result,NAMES
from research_separation_axis import sources,CAL,csv,gzip
from research_panel import FILES,RESULT
from research_exchange_reverse import REPORT as EXT
from research_usage_coverage import REPORT as COV
from research_quality import COVERAGE
from sec_label_union import FIX
from collections import defaultdict
from form13_times import verify_package
REV=receipt(NAMES)
RH='808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910'
from venue_acceptance import REPORT as VTIME
VH='994e0513702d4081e93555cdc6e0a4c0dd253d52f4cf5e72933634bbaba3109c'
from venue_acceptance_check import REPORT as REVIEW
AUDIT='bf4986a2458e21e1e0285cc159f188c12af31006915686b5798e48ede77bc737'
from venue_anchor_history import REPORT as ANCHOR,bind
ANCHOR_HASH='66500200d527a59be1da3e8f319845635eebaf8ccafb97e839ee3ce276f497b5'
from venue_interval_check import REPORT as VCHECK
from venue_header_replay import REPORT as HREC
CHECK_HASH='8e143a0bdbd017f7a4325b67e7f39c8d1416f2758495174031331ac164155de8'
HEADER_HASH='e89b49697eadea7129b4c54c816287b8c1dec3014a657067dfea649ec3883e36'
from datetime import timezone
from zoneinfo import ZoneInfo
from collections import Counter
DEST=OUT/'跨界原件传导'
REPORT=DEST/'申报原时刻与名单复核.json'
POLICY=dict(BASE,目标='逐件核对SEC接收冲突修正对历史日月观察的实际影响。仅采用逐件可还原的原始接收时刻。',
 范围='全部739个冲突、旧日月观察、池外待核与未能配对的主体。核实含历史代码而不含市场标签的线索。',
 输入='两版原行和历史时钟、UTC决策截止、受理复核、申报原文、分时定位与交易场所。',
 业务边界='更正诊断只核受理时钟，禁止当成已经公开或供应商已知。未作资格或收益修订。',
 判断规则='读取申报原头，独立逐件解析申报号、主体、表单、日期和秒数，不按时区差值批改，原值与未裁决冲突保留。',
 容差='两版与原时刻分别按时区精确判断，严格早于实际截止。缺时间不补，不以申报日推定时刻。',
 输出='按申报号与永久号回查历史观察、修订依据与影响，明确无证券标签或旧池之外，逐观察去重。',
 核验依据='原始头文件中的纽约时间，表单名、日期、主编号，实际截止和两版秒值。市场一致性与原时钟分开。',
 独立验收='独立用逆向转换两版时钟精确还原本地日期、时分秒，核全部去重观察与原始申报对账。')
def init(db):
    pins={}
    sources(db,pins,[(HREC,HEADER_HASH,[('受理复核','h')]),(REVIEW,AUDIT,[('时钟差异','t')]),
      (REV,RH,[('反向全表','inv')]),(ANCHOR,ANCHOR_HASH,[('观察定位','a')]),
      (VCHECK,CHECK_HASH,[('分年核查','yr')])])
    db.execute("set timezone='UTC'")
    meta=read(HREC)['source']
    zone=ZoneInfo('America/New_York')
    def tags(text,field):
        return re.findall(r'(?m)^<'+field+r'>([^\r\n]*)',text)
    verified=Counter()
    for co,acc,p,form,fd,prior,latest,ts,status in db.execute("""select h.company,h.adsh,path0,form,filed,h.prior_at,h.latest_index_at,
         corrected_acceptance,status0 from h join t using(adsh,company) where h.path0 is not null""").fetchall():
        f=Path(p);mf=Path(p+'.json')
        check(sha(f)==meta[p] and sha(mf)==meta[str(mf)] and sha(f)==read(mf)['sha256'],'原件')
        pins[p]=sha(f);pins[str(mf)]=sha(mf)
        text=f.read_bytes().decode('latin1')
        if ts is None:verified['unresolved']+=1;continue
        check(tags(text,'ACCESSION-NUMBER')==[acc] and co in tags(text,'CIK') and
             tags(text,'TYPE')==[form] and tags(text,'FILING-DATE')==[fd],acc)
        stamps=tags(text,'ACCEPTANCE-DATETIME')
        match=[(s,v) for s,v in [('OLD_NY',prior),('NEW_NY',latest)] if [v.astimezone(zone).strftime('%Y%m%d%H%M%S')]==stamps]
        check(match==[(status,ts)],'原秒')
        verified[status]+=1
    print('逐件原头',verified,flush=True)
    return pins
def assess(db):
    q=db.execute
    def facts(s):return [list(x) for x in q(s).fetchall()]
    q("""create temp table events0 as select h.adsh,h.company,h.target,h.status0,h.corrected_acceptance,
          h.prior_at,h.latest_index_at,h.cutoff,t.day0::varchar asof_day,h.cross_cut,
          i.id,i.sym0,i.anchor,i.id_state,i.finding,i.in_day,i.in_month,i.venue0,
          h.prior_at<h.cutoff earlier_before,h.latest_index_at<h.cutoff later_before,
          h.corrected_acceptance<h.cutoff confirmed_before,false eligible
       from h join t using(adsh,company) join inv i using(adsh)""")
    check(facts('select count(distinct adsh),count(distinct adsh) filter(where target) from events0')==[[739,284]],'原冲突')
    q("""create temp table trace0 as select e.*,a.d,a.monthly,a.outside0,a.ref,a.rel,
         e.later_before is distinct from e.confirmed_before and e.confirmed_before is not null needs_recheck
         from events0 e join a using(id,asof_day) where e.cross_cut""")
    check(not q("""select * from trace0 where eligible or not outside0 and (not target or not in_day or monthly and not in_month)
          or outside0 and in_day limit 1""").fetchall(),'池子')
    check(not q("""select * from events0 e anti join trace0 z using(adsh,id,anchor) where e.target and e.in_day limit 1""").fetchall(),'漏键')
    q("""create temp table impact as select id,d,monthly,asof_day,outside0,count(distinct adsh) filings,
       countif(confirmed_before is null) pending,countif(confirmed_before) early,countif(not confirmed_before) late,
       countif(id_state='MATCH') joint,countif(needs_recheck) revised,countif(needs_recheck and id_state='MATCH') full_revised,
       false eligible from trace0 group by 1,2,3,4,5""")
    check(facts('select count(distinct adsh) from trace0 where not outside0')==[[284]],'旧池跨界')
    check(not q("""select * from impact i join a using(id,d,monthly) where i.joint<>a.cross_n limit 1""").fetchall(),'申报标签')
    return dict(replay=facts("""select status0,count(*),countif(target),countif(target and corrected_acceptance<cutoff),
       countif(target and corrected_acceptance>=cutoff) from h group by 1 order by 1"""),
       observations=facts("""select outside0,monthly,count(*),countif(pending>0),countif(joint=0),countif(revised>0),
           countif(full_revised>0) from impact group by 1,2 order by 1,2"""),
       forms=facts("""select id_state,count(*),count(distinct adsh),countif(monthly),countif(needs_recheck)
         from trace0 where not outside0 group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("跨界全体","events0","adsh,anchor"),("受理传导","trace0","id,d,monthly,adsh,anchor"),("去重观察","impact","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
