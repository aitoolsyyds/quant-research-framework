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
from venue_header_impact import REPORT as VHIT
from sec_unit_batch import REPORT as B
from sec_units_review import REPORT as UR,ROOT,Cover,norm
from filing_history import fetch
from center import now
from urllib.error import URLError,HTTPError
from collections import Counter
import argparse,time,html
B_HASH='160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe'
U_HASH='3f1bf5019c9e5a84807b1338ca1f0f350e857cef150af2f6789724c6828c53cc'
VC_HASH='8e143a0bdbd017f7a4325b67e7f39c8d1416f2758495174031331ac164155de8'
HI_HASH='a19c240f74e327e99e5b8249092ea9629cc9ec4a326c716601226a9087a3d098'
DEST=OUT/'登记市场争议取证'
REPORT=DEST/'入池登记差异原件.json'
POLICY=dict(BASE,目标='审计三十包中历史入池、当日受理、登记市场非 Nasdaq 的全部有效主体匹配。避免因已有转场标记漏掉交易所疑点。',
 范围='三十包全部入池其他市场代码；既有三组资格调整按原键与原依据交叉，新范围按申报号取正文。',
 判断规则='历史主体、代码、受理日、表单和最新原件主文件按唯一键定位，无标签另行保留，冲突不按优先级删行。',
 输入='交易所反查、受理清单、原有市场取证、资格调整、SEC主文件。只补尚未在档的目标主件。',
 业务边界='申报表的展示和结构标签属同一来源。缺件、代码未匹配或冲突不允许直接改历史资格。',
 输出='逐个原始锚点、主文件与元数据指纹、既有资格调整以及新补入的转场重叠。',
 核验依据='原申报号与SEC完整URL、校验值和覆盖数量。既有独立更正仍按原版保留。',
 独立验收='由当日历史键反推原件及交易所证据，逐项检查是否漏掉旧筛选中已写入其他问题的样本。')
def init(db):
    pins={}
    sources(db,pins,[(REV,RH,[('反向全表','i')]),(VTIME,VH,[('两版受理原行','r')]),
      (B,B_HASH,[('交易所冲突','e')]),(FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('资格调整并集','patch')])])
    check(sha(UR)==U_HASH,'旧件');pins[str(UR)]=U_HASH
    q=db.execute
    q("""create temp table cases as select i.adsh,i.anchor,i.id,i.sym0,i.company,i.form,i.day0::varchar dt,i.title0,i.venue0,
          i.finding,i.market_a,i.market_b,i.context,i.kind0,i.in_month,coalesce(e.route0,'CHAIN_OVERLAP') route0,
          r.primary0,r.member0,r.idx,coalesce(e.route0 in ('ENLC','GM','SLACU'),false) prior_only,
          i.company::bigint::varchar||'/'||replace(i.adsh,'-','')||'/'||r.primary0 rel,false eligible
       from i left join e using(adsh,anchor) left join r on i.company=r.company and i.adsh=r.adsh and r.batch='latest'
       where i.in_day and i.id_state='MATCH' and i.venue0 not in ('NASDAQ','NONE')""")
    check(q("""select count(*),count(distinct(adsh,anchor)),countif(prior_only),countif(route0='CHAIN_OVERLAP'),
       count(rel),count(distinct rel) filter(where not prior_only) from cases""").fetchall()==[(305,305,202,7,304,98)],'范围')
    check(not q("""select * from cases c where c.prior_only and not exists(
        select 1 from patch p where p.id=c.id and p.clock='day' and p.decision=c.dt and p.old_state=1) limit 1""").fetchall(),'旧调整')
    docs=q("""select rel,min(if(route0='CHAIN_OVERLAP',0,if(route0='REVIEW',1,2))) score
        from cases where not prior_only group by rel order by 2,1""").fetchall()
    n=0;pending=0;absent=0;records=[]
    for rel,_ in docs:
        p=ROOT/rel;m=p.with_suffix(p.suffix+'.json')
        check(p.resolve().is_relative_to(ROOT.resolve()) and p.is_file()==m.is_file(),'原件或回执孤立')
        missing=OUT/(p.parent.name+'-404.json')
        if not p.exists() and not missing.exists() and n<LIMIT:
            n+=1
            try:fetch(rel)
            except (URLError,TimeoutError,ConnectionError,ValueError) as err:
                http=getattr(err,'code',None)
                failure=dict(at=now(),kind=type(err).__name__,ref=rel,http=http,retry=getattr(err,'headers',{}).get('Retry-After'))
                if http==404:save_new(missing,failure)
                else:
                    save_new(OUT/('失败-'+str(time.time_ns())+'.json'),failure);raise
            if n%10==0:print(n,rel,flush=True)
        if p.exists():
            meta=read(m)
            check(meta['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and meta['sha256']==sha(p)
                and meta['bytes']==p.stat().st_size,'原文件')
            pins[str(p)]=sha(p);pins[str(m)]=sha(m)
            records.append([rel,'PRESENT',sha(p),sha(m)])
        elif missing.exists():
            check(read(missing)['ref']==rel and read(missing)['http']==404,'归档')
            pins[str(missing)]=sha(missing);records.append([rel,'UNAVAILABLE',None,sha(missing)]);absent+=1
        else:pending+=1
    print('total',len(docs),'fetched',n,'pending',pending,'absent',absent,flush=True)
    if pending:raise SystemExit(0)
    q("create temp table docs(rel varchar,status0 varchar,hash0 varchar,meta varchar)")
    db.executemany('insert into docs values (?,?,?,?)',records)
    return pins
def assess(db):
    return dict(market=[list(x) for x in db.execute("""select route0,count(*),count(distinct id),count(distinct adsh),
         countif(status0='PRESENT'),countif(in_month) from cases left join docs using(rel) group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("争议","cases","adsh,anchor"),("原件","docs","rel")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    ap=argparse.ArgumentParser();ap.add_argument('--fetch-limit',type=int,default=0);LIMIT=ap.parse_args().fetch_limit
    with external_output_lock(M/'首批到达核对.lock'):run()
