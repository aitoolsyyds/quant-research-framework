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
from venue_market_sources import REPORT as SRC
SRC_HASH='163640b5ea8aebbb17f0583ef7d03b74663fbbdfef8d01e455bec6fed96badb5'
from venue_market_display import REPORT as SHOW
SHOW_HASH='8934b835fb4ea25f34b3f81a3a7fef3af854c3a1af3f76942192a0b87ad3408a'
from venue_market_check import REPORT as CK
CK_HASH='baaeb7b6114dc72fc39267553ce3121000a343012638e34e731fd53570000b10'
from issuer_evidence import OUT as IX
from security_sources import OUT as BASESEC,BRANCH
from first_price_documents import target,verify,public
DEST=OUT/'市场变更核对'
REPORT=DEST/'资格边界证据.json'
POLICY=dict(BASE,目标='利用存量档案区分转场、类别和真实冲突，按风险补查发行人及交易所材料。',
 范围='22个原件只有其他市场、标题缩写或未列行的锚点，2015至2025年同一申报主体的上市注册、移除和3.01事件。',
 输入='档案分片按清单逐项验签，复用已有摘牌表和交易所原件。',
 判断规则='保存全期关联候选。仅对观察日或证券段边界正负45日内的8-K第3.01项、25和CERT补齐正文。该窗口仅排序，不代表事件生效范围。',
 容差='同一申报号去重，保留成员名和原始偏移。公司匹配仅提供线索，非证券等价。',
 输出='申报索引、临近证据原件、22项待核范围的完整外连接及缺口。',
 业务边界='不得以受理日推上市、退市日。未命中也保留，交易所对权证或单位的处理不外推普通股。',
 核验依据='逐份验证下载来源、摘要、交易所XML、关联编号和封面范围。',
 独立验收='另从原始证券与原件核对交易所、类别和实际市场日期，不发布候选。')
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(CK,CK_HASH,[('交叉验收','ck')])])
    def pin(p,h):
        check(sha(p)==h,'档案 '+p.name);pins[str(p)]=h;return read(p) if p.suffix=='.json' else str(p)
    idx=pin(IX/'发行人索引.json','0eff07c806797b15cf3f77f1ccebc1f0fe7d33ac79abe536c8f2c1a374e663c3')
    refs=[]
    for k,v in idx['parts'].items():
        parts=pin(IX/k/'回读.json',v)['files']
        for n,h in parts.items():
            f=pin(IX/k/n,h)
            if n=='filings.parquet':refs.append(f)
    check(len(refs)==len(idx['parts']),'分区')
    db.read_parquet(refs).create_view('ff')
    e=BASESEC/'原始键/来源核对.json'
    rm=pin(e,'c032dcc39f17afb4a85149d7b859196e4feaaf5cf023d84e5c32950a692bcc1d')
    db.read_parquet(pin(e.parent/'removal.parquet',rm['files']['removal.parquet'])).create_view('rm')
    q("""create temp table pick as with targets as (select adsh,anchor,id,company,sym,dt,lo0,hi0 from ck where class0 in ('OTHER_VISIBLE','TITLE_SHORT','NO_VISIBLE_ROW')),
  hits as (select d.*,f.*,
    f.filingDate::date-d.lo0::date d_start, f.filingDate::date-d.dt::date d_obs,f.filingDate::date-d.hi0::date d_end,
    r.issuer_cik,r.exchange_cik,r.issuer_file_number,r.class_text,r.class_hint,r.accepted_utc,r.source,r.source_sha256,
    f.cik::bigint::varchar||'/'||replace(f.accessionNumber,'-','')||'/'||f.primaryDocument path0
    from targets d join ff f on f.cik=d.company left join rm r on r.accession=f.accessionNumber where
   f.filingDate between '2015-01-01' and '2025-12-31' and
   (f.form in ('CERT','CERTNAS','CERTARCA','25','25/A','25-NSE','25-NSE/A','8-A12B','8-A12B/A') or
    (f.form in ('8-K','8-K/A') and regexp_matches(f.items,'(^|,)3[.]01(,|$)'))))
   select *,least(abs(d_start),abs(d_obs),abs(d_end))<=45 near0 from hits""")
    check(q('select count(*),count(distinct(adsh,anchor,accessionNumber)),count(distinct adsh),count(source) from pick').fetchall()==[(131,131,19,9)],'触发范围')
    for source,h in q('select distinct source,source_sha256 from pick where source is not null').fetchall():
        pin(BRANCH/source,h)
    n=pending=0;records=[]
    for rel,form,cik,ad,primary in q("""select distinct path0,form,cik,accessionNumber,primaryDocument from pick
           where near0 and form in ('8-K','25','CERT') order by form desc,path0""").fetchall():
        r=dict(form=form,cik=cik,accessionNumber=ad,primaryDocument=primary)
        pdf=form=='CERT'
        url='https://www.sec.gov/Archives/edgar/data/'+rel
        if pdf:
            p,u=target(r);check(u==url,'认证');m=p.with_suffix('.json')
        else:p=ROOT/rel;m=Path(str(p)+'.json')
        guard(p)
        check(p.is_file()==m.is_file() and not p.with_suffix('.part').exists(),'核实未落盘件')
        missing=OUT/(ad+'-404.json')
        if not p.exists() and not missing.exists() and n<LIMIT:
            n+=1
            try:
                if pdf:time.sleep(.55);public(p.name,url)
                else:fetch(rel)
            except (URLError,TimeoutError,ConnectionError,ValueError) as err:
                http=getattr(err,'code',None)
                failure=dict(at=now(),kind=type(err).__name__,ref=rel,http=http,retry=getattr(err,'headers',{}).get('Retry-After'))
                if http==404:save_new(missing,failure)
                else:
                    save_new(OUT/('失败-'+str(time.time_ns())+'.json'),failure);raise
            if n%10==0:print(n,ad,flush=True)
        if p.exists():
            rec=read(m)
            if pdf:verify(p,url,r)
            else:check(rec['bytes']==p.stat().st_size,'长度')
            check(rec['url']==url and rec['sha256']==sha(p),'下载件')
            pins[str(p)]=sha(p);pins[str(m)]=sha(m)
            records.append((ad,str(p),str(m),sha(p),'PRESENT'))
        elif missing.exists():
            check(read(missing)['ref']==rel and read(missing)['http']==404,'缺件')
            pins[str(missing)]=sha(missing);records.append((ad,None,str(missing),None,'404'))
        else:pending+=1
    print('new',n,'pending',pending,flush=True)
    if pending:raise SystemExit(0)
    q('create temp table originals(accessionNumber varchar,local_path varchar,meta varchar,digest varchar,status0 varchar)')
    db.executemany('insert into originals values(?,?,?,?,?)',records)
    return pins
def assess(db):
    q=db.execute
    q("""create temp table scope as select c.adsh,c.anchor,c.id,c.sym,c.dt,c.class0,
        count(p.accessionNumber) references0,countif(p.near0) nearby,countif(o.status0='PRESENT') originals0,count(p.source) xml0,false eligible
        from ck c left join pick p using(adsh,anchor) left join originals o using(accessionNumber)
        where c.class0 in ('OTHER_VISIBLE','TITLE_SHORT','NO_VISIBLE_ROW') group by all""")
    check(q('select count(*),count(distinct adsh) from scope').fetchall()==[(22,22)],'待核')
    return dict(grouped=[list(x) for x in q("""select form,count(*),countif(near0),count(distinct accessionNumber),countif(status0='PRESENT')
        from pick left join originals using(accessionNumber) group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("边界事件","pick","adsh,anchor,accessionNumber"),("原件","originals","accessionNumber"),("范围","scope","adsh,anchor")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    ap=argparse.ArgumentParser();ap.add_argument('--fetch-limit',type=int,default=0);LIMIT=ap.parse_args().fetch_limit
    with external_output_lock(M/'首批到达核对.lock'):run()
