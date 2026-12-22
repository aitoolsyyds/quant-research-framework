"""Retrospective label evidence. Do not expose terminal events on a feature path."""
from center import O,M,V,guard,sha,check,read,Path,external_output_lock
from governance import WORK,PLAN,RULE,SNAP
from normalize import connect
from research_gp_packages import persist
from research_separation_axis import sources
from research_usage_coverage import LAB
from label_inputs import VERSION,REPORT as LI
from label_terminal import RESULT as LT,POLICY as BASE
from label_inputs_check import PROOF as LP,check_source
from settlement_index import REPORT as SET
from settlement_index_check import PROOF as SP
from venue_exit_check import REPORT as EXIT,REPLAY,RP_HASH,BRANCH,ROOT,ENDS,END_HASH,VTIME,VH
from evidence import save_new
from review_amounts import clean
from datetime import datetime
from tempfile import TemporaryDirectory
from collections import Counter,defaultdict
from decimal import Decimal
from xml.etree import ElementTree as ET
import re,csv,html,json
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
XH='e276327aecfe1c1aa11b26dfac14d528f663fd2ec696587346f2423027b04419'
LH='c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107'
LT_H='6ffed6d665197fcf7b864b5f004d05fcd9c455569978a38f5f8e4aa1cf857b2b'
SET_H='83f1df1968512356339ec5e08460201952df513de64b14ff90ac583b3170be70'
SP_H='2c16375a08c8056531028a26634e09f6707291815b829a50fb78438abf56312f'
def bind(pins,p,h):
    check(sha(p)==h and pins.get(str(p),h)==h,'输入 '+str(p))
    pins[str(p)]=h
    return str(p)
def create(db,t,schema,records):
    db.execute(f'create temp table {t}({schema})')
    if records:
        cols=list(zip(*records,strict=True))
        db.execute(f"insert into {t} select "+','.join(['unnest(?)']*len(cols)),list(map(list,cols)))
from terminal_redemption import REPORT as REDEMPTION,NEWS
RD_H='d6067a59360829ca7457841719421d494d6a7643a2f06b69d62067837af24481'

DEST=OUT/'撤回证券逐类定位'
REPORT=DEST/'多证券通知与原始观察.json'
POLICY=dict(BASE,目标='补核同一撤回通知列出多类证券而旧提示只写单位或权证的问题。按合约与证券分别寻找可用线索。',
 范围='全部2033个月度窗口、2020个去重事件。反读全部关联25-NSE及同一档号的8-K。无命中保留。',
 输入='原始XML、已固定退市范围及交叉索引、原收益观察、原历史证券期间及调整候选。',
 判断规则='按通知顺序标出单列普通股、其他股份口径、单位与其他产品。作为单位组成或存托凭证基础的普通股不算独立股份。含普通股的多产品通知不自动分配到任何一个类别。',
 业务边界='只保留定位。档号匹配、存在普通股、主体一致与按时受理各自不能证明原持有、应有对价、实际发生支付或当时可见。',
 容差='原证券号、日期、档案号和表单号精确，声明文本仅折叠空白。档号不能用空值匹配。',
 输出='保留旧标签、原始申报号及文字、产品提示、2.01及3.01档号匹配、零匹配及多重匹配、旧窗口以及未改动的支付状态。',
 独立验收='按另一种解析对照SEC原件和独立状态表、实际日期及全量窗口键，检查多股类、权证、单位与存托凭证的反例。')
def classify(s):
    x=' '.join(s.casefold().split())
    base=re.split(r'\b(?:consisting|representing|convertible into|exercisable)\b',x)[0]
    terms=re.findall(r'\b(?:common (?:stock|shares?)|ordinary shares?)\b',base)
    other=bool(re.search(r'\b(?:warrants?|rights?|units?|preferred|depositary|notes?|bonds?)\b',base))
    if not terms:return 'NO_EXPLICIT_COMMON'
    if len(terms)>1:return 'MULTIPLE_SHARE_TITLES'
    if other:return 'MIXED_EXPLICIT_COMMON'
    return 'SHARE_TITLE'
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(REDEMPTION,RD_H,[('终止观察','trace')]),(EXIT,XH,[('末端冲突','risk')])])
    bind(pins,SET,SET_H);bind(pins,SP,SP_H)
    registry=read(SET)
    for p,h in registry['inputs'].items():bind(pins,Path(p),h)
    events=[];links=[];notices=[];files=[];roles={}
    for x in registry['events']:
        uid=int(x['id'].split(':')[1]);key=[uid,x['day']]
        check(x['payment'] is None and not x['eligible'],'旧结论')
        events.append([*key,x['ticker'],x['cik'],x['category'],x['kind'],len(x['windows']),len(x['notices']),len(x['filings']),
            any(a[1]=='bankruptcyliquidation' for a in x['actions'])])
        links.extend([*key,*row] for row in x['windows'])
        for f in x['filings']:
            files.append([*key,f['accessionNumber'],f['fileNumber'],f['filingDate'],f['acceptanceDateTime'],f['form'],f['items']])
        for n in x['notices']:
            p=BRANCH/n['source'];bind(pins,p,n['source_sha256']);a=n['accession']
            if a not in roles:
                xml=ET.parse(p).getroot()
                val=lambda k:' '.join((xml.findtext(k) or '').split())
                orig=val('descriptionClassSecurity')
                check(val('issuer/cik')==n['issuer_cik'] and val('issuer/fileNumber')==n['issuer_file_number'] and
                    val('exchange/cik')==n['exchange_cik'] and orig==' '.join(n['class_text'].split()),'原文 '+a)
                roles[a]=(n['source_sha256'],orig,classify(orig))
            h,title,kind=roles[a]
            check(h==n['source_sha256'] and n['issuer_cik']==x['cik'],'事件主体')
            notices.append([*key,a,n['issuer_cik'],n['issuer_file_number'],n['filing_date'],n['accepted_utc'],title,n['class_hint'],kind,n['source'],h])
    create(db,'events','id int,dt varchar,ticker varchar,cik varchar,category varchar,hint varchar,windows0 int,notices0 int,filings0 int,liq boolean',events)
    create(db,'links','id int,dt varchar,d varchar,entry varchar,bound varchar,enter_state int,exit_state int',links)
    create(db,'filings','id int,dt varchar,adsh varchar,number0 varchar,filed varchar,stamp0 varchar,form varchar,items varchar',files)
    create(db,'notices','id int,dt varchar,accession varchar,issuer varchar,number0 varchar,filed varchar,stamp0 varchar,title varchar,legacy varchar,product varchar,source varchar,source_hash varchar',notices)
    return pins
def assess(db):
    q=db.execute
    facts=lambda s:[list(x) for x in q(s).fetchall()]
    for k,a,b in [('Unit consisting of one common stock and half of a warrant','NO_EXPLICIT_COMMON',0),
      ('American Depositary Shares, each representing three ordinary shares','NO_EXPLICIT_COMMON',0),
      ('Common units','NO_EXPLICIT_COMMON',0),('Warrants','NO_EXPLICIT_COMMON',0),
      ('Class A Common Stock, Unit, Warrant','MIXED_EXPLICIT_COMMON',1),
      ('Class A Ordinary Shares, Rights, Units','MIXED_EXPLICIT_COMMON',1),
      ('Series A Common Stock & Series B Common Stock','MULTIPLE_SHARE_TITLES',1),
      ('Class A Common Stock','SHARE_TITLE',1)]:
        check(classify(k)==a and (a!='NO_EXPLICIT_COMMON')==bool(b),'工具反例')
    check(facts('select count(*),count(distinct(id,dt)),sum(windows0),sum(notices0),countif(liq) from events')==[[2020,2020,2033,1628,541]],'范围')
    check(facts('select count(*),count(distinct accession),count(distinct(id,dt,accession)) from notices')==[[1628,1587,1628]],'公告')
    q("""create temp table map0 as select n.*,f.adsh,f.form,f.stamp0 filing_stamp,f.items,
        list_contains(string_split(f.items,','),'2.01') transaction0,list_contains(string_split(f.items,','),'3.01') listing0,
        n.product<>'NO_EXPLICIT_COMMON' and n.legacy not in ('common_text_candidate','ordinary_text_candidate') added0,
        false eligible from notices n left join filings f on n.id=f.id and n.dt=f.dt and n.number0=f.number0 and length(trim(n.number0))>0""")
    q("""create temp table detail as with matches as (
        select id,dt,count(distinct accession) matched,
        count(distinct accession) filter(where product<>'NO_EXPLICIT_COMMON') equity_title,
        count(distinct accession) filter(where added0) expanded,
        count(distinct accession) filter(where added0 and transaction0) add_deal,
        count(distinct accession) filter(where added0 and listing0) add_listing,
        count(distinct adsh) file_links from map0 group by id,dt)
        select e.*,coalesce(equity_title,0) equity_title,coalesce(expanded,0) expanded,
           coalesce(add_deal,0) add_deal,coalesce(add_listing,0) add_listing,coalesce(file_links,0) file_links,
           case when e.notices0=0 then 'NO_NOTICE' when equity_title=0 then 'NO_SEPARATE_SHARE_TERM'
             when equity_title>1 then 'MORE_THAN_ONE_NOTICE' when expanded>0 then 'ADDITIONAL_TITLE'
             else 'EXISTING_TITLE' end route0,false eligible
        from events e left join matches using(id,dt) where e.notices0=coalesce(matched,0)""")
    q("""create temp table span as select l.*,e.ticker,e.cik,e.liq,e.route0,e.equity_title,e.expanded,e.add_deal,e.add_listing,
       t.alert,t.risk,t.confirmed_payment,t.eligible from links l join detail e using(id,dt)
       join trace t using(id,dt,d,entry,bound,enter_state,exit_state,ticker)
       where t.monthly and t.payment_review and e.liq=t.liquidation""")
    check(facts('select count(*),count(distinct(id,d)),count(distinct(id,dt)),count(confirmed_payment),countif(eligible) from span')==[[2033,2033,2020,0,0]],'窗口')
    return dict(routes=facts('select route0,count(*),countif(liq),countif(expanded>0),countif(add_deal>0),countif(add_listing>0) from detail group by 1 order by 1'),
      groups=facts('select product,count(*),count(distinct accession) from notices group by 1 order by 1'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("撤回原件","notices","id,dt,accession"),("档号联系","map0","id,dt,accession,adsh"),("事件清单","detail","id,dt"),("窗口清单","span","id,d,dt"),("所有申报","filings","id,dt,adsh")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
