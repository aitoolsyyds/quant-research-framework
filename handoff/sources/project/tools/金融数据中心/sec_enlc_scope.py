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

from sec_notes_source import sec
from center import now
from tempfile import TemporaryDirectory
from evidence import save_new
from xml.etree import ElementTree as ET
import re,time
DIR=O/'01_原始数据源/SEC/原始申报文件/876661/000087666125000059'
def nse(online):
    guard(DIR,2<<30)
    f=DIR/'来源.json'
    if not DIR.exists():
        check(online,'缺纽约交易所证据')
        DIR.parent.mkdir(parents=True,exist_ok=True)
        with TemporaryDirectory(dir=DIR.parent) as t:
            batch=Path(t);doc={}
            for name in ['primary_doc.xml','ruleprovisionnotice.htm']:
                url='https://www.sec.gov/Archives/edgar/data/876661/000087666125000059/'+name
                time.sleep(1)
                with sec(url) as r:
                    data=r.read(1<<20)
                    check(r.geturl()==url and r.status==200 and len(data)<1<<20 and
                       (not r.headers.get('Content-Length') or int(r.headers['Content-Length'])==len(data)),'响应')
                    if name.endswith('xml'):check(ET.fromstring(data).tag=='notificationOfRemoval','申报')
                    else:check(b'0.1412' in data and b'January 31, 2025' in data,'附件')
                    p=batch/name;p.write_bytes(data)
                    doc[name]=dict(url=url,bytes=len(data),at=now(),sha256=sha(p))
            save_new(batch/f.name,doc);batch.rename(DIR)
    rec=read(f)
    for name,d in rec.items():
        check(sha(DIR/name)==d['sha256'] and d['url']=='https://www.sec.gov/Archives/edgar/data/876661/000087666125000059/'+name,'交易所原件')
    return rec

from sec_notes_reverse import receipt
from research_route import REPORT as ROUTE
from research_same_day import inputs
from research_panel import SRC
from sec_snapshot import PACKAGE,RECEIPT
from research_venue import lookup
from filing_history import fetch
from issuer_period_cover import Text
import sys
NAMES='2018q4 2019q2 2019q3 2019q4 2020q4 2021q4 2022q4 2023q4 2024q4 2025_10 2025_11 2025_12 2025q3'.split()
DEST=OUT/'证券资格更正'
REPORT=DEST/'ENLC市场和证券类别.json'

POLICY=dict(BASE,目标='更正两版行情主档都归为Nasdaq普通股的ENLC历史研究资格，验证旧观察和全横截面影响。',
 输入='纽约证券交易所25-NSE及附件、SEC申报历史、11份年报、合并8-K、13个批次的证券披露、行情主档与公司行动、旧资格和528个观察文件。',
 范围='限于永久编号187108、CIK 0001592000、ENLC确切区间与冻结旧研究键。前身、继承人、其他同码和范围外日期不继承。本次不改原始行情与旧结果。',
 判断规则='两条路径读可见表头。核实市场、证券类别、主体、上市起点、交易暂停、换股事件，独立核对首批实际使用键与日期。以证券类别不属于普通股为充分排除依据，保留交易所连续区间的证据边界。',
 业务边界='仅更正历史名单归类，逐键锁定版本。保留未证实的历史可用时刻。每个旧键保留原始状态，不改写历史试算。未发布，不授权训练、重算、排名或策略切换。',
 输出='原文位置、纽约交易所独立依据、按证券日的更正层、受影响四用途旧键及复验队列、横截面影响。收益标签单列，不作收益计算。',
 独立验收='原始表头与独立HTML解析器相互校核。交易所与公司分开验。全528个冻结批次重新取旧键与面板逐一比对，核算范围差集、历史队列交集，回退只需停用本层。')
def filings(pins,online):
    check(sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0' and sha(PACKAGE)==read(RECEIPT)['digest'],'SEC归档')
    for p in (RECEIPT,PACKAGE):pins[str(p)]=sha(p)
    with ZipFile(PACKAGE) as z:
        obs=sorted(r for r in lookup(z,1592000) if r[1]=='10-K' or r[1] in ('25-NSE','8-K') and r[0]=='2025-01-31')
    check(len(obs)==13 and [r[0][:4] for r in obs if r[1]=='10-K']==list(map(str,range(2014,2025))),'申报范围')
    root=O/'01_原始数据源/SEC/原始申报文件'
    cls='Common Units Representing Limited Liability Company Interests'
    exchange='The New York Stock Exchange'
    evidence=[]
    for date,kind,_,rel,stamp in obs:
        if kind=='25-NSE':
            check(rel=='1592000/000087666125000059/xslF25X02/primary_doc.xml','交易所主体')
            continue
        p=root/rel;check(online or p.exists(),'缺原件')
        rc,t=fetch(rel)
        for path in [p,p.with_suffix('.htm.json')]:pins[str(path)]=sha(path)
        idx,row=next((i,v) for i,v in enumerate(rows(p),1) if exchange in v)
        check(row.startswith('Common Units Representing Limited') and row.endswith(exchange),'表头')
        doc=Text();doc.feed(p.read_text(errors='strict'));doc.close()
        body=' '.join(' '.join(doc.parts).replace(chr(8203),'').split())
        ix=body.index(exchange);head=body[ix-90:ix+60]
        check(cls in ' '.join(head.replace(exchange,' ').split()) and 'Common Units' in head and
           (date<'2020' or 'ENLC' in head),'独立原文')
        if date=='2014-03-31':
            check('common units began trading on the New York Stock Exchange (“NYSE”) on March 10, 2014' in t,'起点')
        if kind=='8-K':
            check('suspend trading of the EnLink Units on the NYSE prior to the opening of trading on January 31, 2025' in t
              and '0.1412 shares' in t,'合并')
        evidence.append([date,kind,stamp,rel,rc['sha256'],idx,ix])
    doc=nse(online)
    for p in [DIR/'来源.json',DIR/'primary_doc.xml',DIR/'ruleprovisionnotice.htm']:pins[str(p)]=sha(p)
    xml=ET.parse(DIR/'primary_doc.xml')
    check(xml.findtext('exchange/cik')=='0000876661' and xml.findtext('issuer/cik')=='0001592000' and
       xml.findtext('descriptionClassSecurity')==cls and xml.findtext('signatureData/signatureDate')=='2025-01-31','交易所通知')
    t=clean((DIR/'ruleprovisionnotice.htm').read_text())
    check(all(term in t for term in ['New York Stock Exchange','EnLink Midstream, LLC','0.1412',
        'ONEOK, Inc.','February 11, 2025','suspended from trading on January 31, 2025','before market open on January 31, 2025']),'换股与停牌')
    return dict(issuer=evidence,exchange=doc,category=cls,opening='2014-03-10',suspended='2025-01-31',
         planned_removal='2025-02-11',consideration='0.1412 OKE before separate analysis of fractions and other rights')
def build(db,online):
    pins=inputs(db);q=db.execute
    ev=filings(pins,online)
    for view,r,h,name in [('inv',receipt(NAMES),'07dcbb518a361929a4d1ff4197c0cd78759647d4ea61923084a741241bbbd0e0','反向全表'),
          ('oldqueue',ROUTE,'7036b93e3970bad9172314253782919aae35c6b25c75b0d1623e512622ca24f5','旧键待核')]:
        f=r.parent/(name+'.parquet')
        check(sha(r)==h and sha(f)==read(r)['files'][f.name],'关联来源')
        pins[str(r)]=h;pins[str(f)]=sha(f);db.read_parquet(str(f)).create_view(view)
    check(q("""select count(*),count(distinct adsh),countif(venue0='NYSE' and market_a='NASDAQ' and market_b='NASDAQ'
        and title0 like 'Common Units%' and company='0001592000' and in_day)
        from inv where id=187108""").fetchall()==[(31,31,31)],'申报复核')
    check(q("""select count(*) from acts where action='acquisitionstock' and ticker='ENLC' and contraticker='OKE'
        and date='2025-01-30' and value::decimal(18,8)=0.1412""").fetchall()==[(1,)],'旧值的换股比例')
    q("""create temp table overlay as select p.*,i.sym,m.cik,m.venue source_venue,m.categories source_classes,
      'NYSE' documented_listing,'LLC_COMMON_UNITS' corrected_type,true old_in_scope,false corrected_in_scope,
      'ENLC_WRONG_CLASS_AND_VENUE' review_reason,false eligible
      from panel p join intervals i on i.id=p.id and i.lo<=p.asof_day and i.hi>p.asof_day
      join master m on m.permaticker=p.id::varchar and m.price_role='stocks'
      where p.id=187108 and p.asof_day>='2015-01-01' and p.asof_day<'2025-01-31' and i.sym='ENLC'
        and m.cik='0001592000' and m.categories=['Domestic Common Stock'] and m.venue='NASDAQ'""")
    check(q("""select count(*),count(distinct (d,monthly)),countif(monthly),count(known_from) from overlay""").fetchall()
           ==[(2654,2654,120,0)] and not q("select 1 from panel anti join overlay using(id,d,monthly) where id=187108 limit 1").fetchall(),'完整隔离')
    q("""create temp table delta0 as select id,d,asof_day,cutoff_utc,if(monthly,'MOM12_1','ROC10') purpose,
          a_change input_mask,review_reason venue_hold from overlay
        union all select id,d,asof_day,cutoff_utc,if(monthly,'GP_AT','NATR14'),b_change,review_reason from overlay""")
    src=SRC/'范围.json'
    check(sha(src)=='23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e','范围')
    pins[str(src)]=sha(src)
    paths=read(src)['files']
    check(len(paths)==528,'批次')
    q("""create temp table actual0(purpose varchar,d varchar,cutoff_utc varchar,formula varchar)""")
    for lane,purpose,source in [('fiscal','GP_AT','JKP153:gp_at'),('month56','MOM12_1','JKP153:ret_12_1'),('price77','NATR14','TALIB::NATR'),('price188','ROC10','TALIB::ROC')]:
        items=[d['scope'] for d in paths.values() if d['lane']==lane]
        check(len(items)==132,'批数')
        for item in items:
            p=Path(item['path']);check(sha(p)==item['sha256'],'原范围')
            pins[str(p)]=sha(p)
        q("""insert into actual0 select ?,observation_date,cutoff_utc,formula_version from read_parquet(?,hive_partitioning=false)
           where security_id='SHARADAR:187108' and source_id=?""",[purpose,[v['path'] for v in items],source])
    check(not q("""select 1 from actual0 full join delta0 using(purpose,d,cutoff_utc)
         where actual0.d is null or delta0.d is null limit 1""").fetchall(),'实际批次与面板差异')
    q("""create temp table additions as select a.*,b.formula from delta0 a join actual0 b using(purpose,d,cutoff_utc)""")
    check(q("""select count(*),count(distinct (purpose,id,d)),countif(input_mask<>0) from additions""").fetchall()==[(5308,5308,0)]
          and not q('select 1 from oldqueue where id=187108 limit 1').fetchall(),'旧复验重叠或影响')
    q("""create temp table pending as select *,false added from oldqueue union all
        select id,d,asof_day,purpose,input_mask,venue_hold,true from additions""")
    q("""create temp table affected as select p.monthly,p.d,p.asof_day,count(*) n_before,
        countif(p.id<>187108) n_without_enlc,countif(p.id=193197) prior_gm,
        true revalidate_cross_section,true review_label_membership,false eligible
        from panel p join overlay o using(monthly,d,asof_day) group by 1,2,3""")
    check(q('select count(*),countif(n_before=n_without_enlc+1) from affected').fetchall()==[(2654,2654)],'观察时点')
    stats=dict(queue=[list(z) for z in q("""select purpose,count(*),countif(added),count(distinct (id,d))
          from pending group by 1 order by 1""").fetchall()],cross=[list(z) for z in q("""select monthly,count(*),sum(n_before),sum(prior_gm)
        from affected group by 1 order by 1""").fetchall()])
    check(all(z[1]==z[3] for z in stats['queue']),'队列唯一')
    return pins,ev,stats
def run(online):
    guard(OUT,6<<30);OUT.mkdir(parents=True,exist_ok=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,ev,stats=build(db,online)
        files=persist(db,Path(tmp),[('更正层','overlay','monthly,d'),('实际依赖','additions','purpose,d'),
             ('复验并集','pending','purpose,id,d'),('原横截面影响','affected','monthly,d')])
        doc=dict(program=sha(SCRIPT),source=pins,policy=POLICY,files=files,stats=stats,proof=ev,eligible=False,applied=0,
          hold_keys=2654,version=RULE,snapshot=V,plan=sha(PLAN),manual=VERSION)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'附注补核.lock'):run('--fetch' in sys.argv[1:])
