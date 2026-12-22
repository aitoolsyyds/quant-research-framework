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
from venue_market_events import REPORT as EVENTS
EVENTS_HASH='479d3d8201d35da0b8305fd2263a0794d34d55919c58df108630c972b3aec422'
from research_panel import STOCKS,MASTER
from governance import SNAP
SF='f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f'
SNP='de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df'
from venue_end_quotes import REPORT as ENDS
END_HASH='b1d028f7967c537a6cf5e8ea84b06203826d9ae0c434a422f7d1b0b5bca83d48'
from venue_end_replay import REPORT as REPLAY
RP_HASH='3b3b45c549d063cf2df7e45ece4eb9cf18425b781d1c2899dc665ac1e6576a20'
from research_exchange_reverse import STATUS,INDEP,SCOPE,PROOFS
from event_tape import ROOT as FIN,URL,HEAD
from xml.etree import ElementTree as ET
import subprocess
DEST=OUT/'市场资格与末端冲突'
REPORT=DEST/'申报与交易日异议.json'
POLICY=dict(BASE,目标='核对证券转场和退市前疑似延用成交量，确认资格核验和事后可执行性差异。',
 范围='储存22个锚点中全部临近的11件批准函，复核47个异常代码在旧观察轴命中的5处，重点查未调整的两处。',
 输入='批准函、交易所状态、8-K原文、逐件25-NSE、FINRA报送与两套行情尾端的回验。',
 判断规则='批准函说明上市获批，不代表任何指定日期实际交易。同股类的实际新增、暂停、移除日独立列示。请求暂停不等于实际停牌。发行人明确称最后交易日与行情相悖时按冲突处理。',
 容差='交易日期精确、时钟保留UTC。报送缺行不能证明无交易。金额面值差异明确单列。',
 业务边界='只作事后风险隔离。两项证据都晚于原决策时钟，不剔除原样本、不作特征，价格和成交量不改为零。未确认执行价格与赎回、终止对价均禁止放行。',
 输出='11份批准、已定位日历事件、逐日监管报送及对照、两处尾端争议与原始证据、原调整位置。',
 核验依据='原件指纹、SEC时钟、日历与报送页行、旧观察和新旧价格原行，包含对照例与未解决项。',
 独立验收='独立读取末两行、交易所XML、批准原件、公司申报和监管报送。复查时间顺序和同码单位。')
DAYS=['20230511','20230512','20230515','20230516','20240815','20240816','20240819','20240821']
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(EVENTS,EVENTS_HASH,[('边界事件','ef'),('范围','scope'),('原件','eo')]),
        (CK,CK_HASH,[('交叉验收','ck')]),(REPLAY,RP_HASH,[('观察匹配','hit'),('优先复核','ep')]),
        (ENDS,END_HASH,[('末两行','eq')]),(VTIME,VH,[('两版受理原行','rv')])])
    def pin(p,h):
        check(sha(p)==h,'指纹 '+p.name);pins[str(p)]=h
    pin(MASTER,'2690def0a70b0affd344cb4b38f5f5eba40f577b3bfee41253ffc0ae95fb63db')
    db.read_parquet(str(MASTER)).create_view('ma')
    pin(RESULT,'2b462a339b884218810fd600a77ac97887aa18280578a21bc96c3f6efec13262')
    paths=[]
    for y,h in read(RESULT)['parts'].items():
        folder=RESULT.parent/y;pin(folder/'摘要.json',h);v=folder/'输入状态.parquet'
        pin(v,read(folder/'摘要.json')['file']);paths.append(str(v))
    db.read_parquet(paths,hive_partitioning=False).create_view('panel')
    en=BASESEC/'原始键/removal.parquet'
    pin(en,'1ad226a3736e49ff7c6b91c0aefd8f45afacd51a48c364290882b482eb5de74b')
    db.read_parquet(str(en)).create_view('rm')
    for p,h in read(EVENTS)['source'].items():
        if not p.endswith('.parquet'):pin(Path(p),h)
    cert=[]
    for sym,ad,anchor,num,path,dig in q("""select sym,adsh,anchor,accessionNumber,local_path,digest
           from ef join eo using(accessionNumber) where form='CERT' order by sym""").fetchall():
        p=Path(path);pin(p,dig)
        body=' '.join(subprocess.check_output(['/opt/homebrew/bin/pdftotext','-layout',str(p),'-'],text=True).split())
        if num.startswith('0001354457-'):
            check('The Nasdaq Stock Market' in body and 'approved by the Exchange' in body,'交易所')
            agency='NASDAQ'
            who,=re.findall(r'received from (.*?) \(the "Registrant"\)',body)
            title,=re.findall(r'following securit(?:y|ies|y\(ies\)):? (.*?) We further',body)
        else:
            check('New York Stock Exchange certifies its approval' in body and sym=='BOMN','转出')
            agency='NYSE'
            (title,who),=re.findall('registration of the (.+?), of (.+?) under the Exchange Act',body)
        check('common stock' in title.lower(),'类别')
        cert.append([sym,ad,anchor,num,agency,who,title])
    check(len(cert)==11,'函件')
    q('create temp table cert(sym varchar,adsh varchar,anchor bigint,accessionNumber varchar,agency varchar,registrant varchar,listed varchar)')
    db.executemany('insert into cert values(?,?,?,?,?,?,?)',cert)
    marks=[]
    for (lo,hi),h in zip(SCOPE[1:],PROOFS,strict=True):
        f=INDEP/(lo+'.json');v=STATUS/f.name
        pin(f,h);pin(v,read(f)['window']);data=read(v)
        marks.extend([[lo,*r] for r in data['records'] if r[2]<='2026-01-02' and r[3] in {x[0] for x in cert}|{'CVIIU','CVIIW'}])
        for page in data['pages']:
            p=Path(page['file']);pin(p,page['sha256']);pin(p.with_suffix('.json'),page['proof'])
    q('create temp table marks(batch varchar,page int,line0 int,day0 varchar,sym varchar,issuer varchar,event varchar,n1 varchar,n2 varchar,n3 varchar)')
    db.executemany('insert into marks values(?,?,?,?,?,?,?,?,?,?)',marks)
    samples=[]
    for date in DAYS:
        p=FIN/('CNMSshvol'+date+'.txt');m=p.with_suffix('.json');r=read(m)
        pin(m,sha(m));pin(p,r['sha256'])
        check(r['url']==URL+p.name and r['path']==str(p),'报送')
        rows=p.read_text(encoding='ascii').splitlines()
        check(int(rows[-1])==len(rows)-2 and rows[0].split('|')==HEAD,'头尾')
        found={}
        for j,line in enumerate(rows[1:-1],2):
            d,s,short,exempt,volume,markets=line.split('|')
            check(date==d and s and s not in found and markets and Decimal(volume)>=0,'日报键')
            found[s]=(j,volume,markets)
        for code in (['VMGA','VMGAU','VMGAW'] if date.startswith('2023') else ['CVII','CVIIU','CVIIW']):
            samples.append([date,code,*found.get(code,(None,None,None)),len(found)])
    q('create temp table tx(day0 varchar,sym varchar,line0 int,volume varchar,markets varchar,denom int)')
    db.executemany('insert into tx values(?,?,?,?,?,?)',samples)
    refs=[]
    cases=[
       ('CVII','0001104659-24-090907','0001354457-24-000582','The last day of trading of the Class A Common Stock, warrants and units of Churchill on Nasdaq was August 16, 2024','E','LAST_DAY_CONFLICT'),
       ('VMGA','0001564590-23-007357','0001354457-23-000352','effective before the opening of trading on May 15, 2023','D','SUSPENSION_REQUEST')]
    for sym,ad,rem,statement,status,reason in cases:
        (company,stamp,primary,issuer,src,dig,details,received),=q("""select rv.company,rv.stamp,rv.primary0,
            rm.issuer_cik,rm.source,rm.source_sha256,rm.class_text,rm.accepted_utc
            from rv join rm on rv.company=rm.issuer_cik where rv.batch='latest' and rv.adsh=? and rm.accession=?""",[ad,rem]).fetchall()
        xml=BRANCH/src;pin(xml,dig);root=ET.parse(xml).getroot()
        check(root.findtext('.//{*}issuer/{*}cik')==issuer and root.findtext('.//{*}exchange/{*}cik')=='0001354457'
             and root.findtext('.//{*}descriptionClassSecurity')==details and 'Class A Common Stock' in details,'交易所股类')
        p=ROOT/str(int(company))/ad.replace('-','')/primary;m=Path(str(p)+'.json')
        check(read(m)['url']=='https://www.sec.gov/Archives/edgar/data/'+str(p.relative_to(ROOT)),'发行人')
        pin(m,sha(m));pin(p,{'VMGA':'0cc50494709bac50f440cdaa6b824b78dc8d5562f4b48c80ed91e3c83bc17391'}.get(sym,read(EVENTS)['source'].get(str(p))))
        body=clean(p.read_text());pos=body.index(statement)
        if sym=='VMGA':
            check('requested that Nasdaq (A) suspend trading' in body[pos-440:pos],'请求')
            before=ROOT/'1875943/000156459023006982/vmga-8k_20230504.htm'
            pin(before,'ffe446a62be00d2392e5c2d451b2b68dc48b9a7e7eb0ed43b7b1423be1e99fa0')
            c=Path(str(before)+'.json');pin(c,sha(c));check(read(c)['sha256']==sha(before) and
                'the Public Shares will be deemed cancelled' in clean(before.read_text()),'早期公告')
        refs.append([sym,company,ad,stamp,rem,received,details,reason,statement,pos,status])
    q('create temp table refs0(ticker varchar,cik varchar,adsh varchar,issuer_stamp varchar,removal varchar,form25_stamp varchar,classes varchar,issue varchar,statement varchar,pos0 int,risk varchar)')
    db.executemany('insert into refs0 values (?,?,?,?,?,?,?,?,?,?,?)',refs)
    return pins
def assess(db):
    q=db.execute
    facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table approvals as select s.*,c.agency,c.registrant,c.listed,c.accessionNumber,e.fileNumber,
           e.filingDate,e.acceptanceDateTime,k.title0,k.lo0,k.hi0,m.issuer,m.day0 added0,m.page,m.line0,
           case when c.agency is null then 'UNRESOLVED' when c.sym='SFE' then 'PAR_REVIEW'
           when c.agency='NYSE' then 'OUTGOING_APPROVAL'
           when m.day0 is not null then 'ADDITION_MATCH' else 'APPROVAL_ONLY' end evidence0
        from scope s join ck k using(adsh,anchor,sym,id) left join cert c using(adsh,anchor,sym)
        left join ef e on c.accessionNumber=e.accessionNumber and e.adsh=c.adsh and e.anchor=c.anchor
        left join marks m on c.sym=m.sym and k.lo0=m.day0 and m.event='Security Additions'""")
    check(facts("select count(*),count(agency),countif(evidence0='ADDITION_MATCH') from approvals")==[[22,11,2]],'新增')
    check(facts("select count(*) from approvals where sym='SFE' and contains(listed,'$.01') and contains(title0,'$0.10')")==[[1]],'票面')
    q("""create temp table tail_risk as select h.*,p.cutoff_utc,e.line0,e.prior_day,e.prior_line,z.open,z.close,z.volume,
       r.* exclude(ticker),f.line0 report_line,f.volume reported,
       r.issuer_stamp::timestamptz>p.cutoff_utc::timestamptz issuer_later,
       r.form25_stamp::timestamptz>p.cutoff_utc::timestamptz exchange_later
       from hit h join ep e on h.id::varchar=split_part(e.security_id,':',2) and h.dt=e.dt
       join eq z on z.ticker=h.ticker and z.date=h.dt
       join panel p on (h.id,h.d,h.monthly,h.asof_day)=(p.id,p.d,p.monthly,p.asof_day)
       join ma on ma.security_id=e.security_id and ma.ticker=e.ticker
       left join refs0 r on ma.ticker=r.ticker and ma.cik=r.cik
       left join tx f on f.sym=h.ticker and f.day0=replace(h.dt,'-','')""")
    check(facts("""select count(*),countif(adjustment),countif(not adjustment and issuer_later and exchange_later
         and reported is null and decided0 and not observed0 and issue is not null) from tail_risk""")==[[5,3,2]],'日期')
    check(facts("""select day0 from marks where sym='CVII' and event in ('Security Additions','Issue Suspensions',
        'Issue Deletions') and contains(issuer,'Class A Common Stock') order by day0""")==[['2024-02-05'],['2024-08-20'],['2024-08-29']],'事件')
    check(facts("select count(*),countif(line0 is not null and day0='20240816'),countif(line0 is null and day0 in ('20230515','20240819')) from tx")==[[24,3,6]],'监管')
    return dict(certificates=facts('select evidence0,count(*) from approvals group by 1 order by 1'),
        issues=facts('select adjustment,risk,issue,count(*) from tail_risk group by 1,2,3 order by 1,2,3'),
        days=facts('select day0,count(*),count(line0) from tx group by 1 order by 1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("批准函复核","approvals","adsh,anchor"),("事件原行","marks","batch,page,line0"),("监管成交对照","tx","day0,sym"),("末端冲突","tail_risk","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
