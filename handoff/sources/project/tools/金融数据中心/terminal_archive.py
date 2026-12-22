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
from terminal_notice_roles import REPORT as NT
NT_H='9c11e9ec77ce8068761e0530db48d040b184ec23d5652e6d473c6d49c678f41b'
from venue_anchor_history import REPORT as AN
ANH='66500200d527a59be1da3e8f319845635eebaf8ccafb97e839ee3ce276f497b5'
from session_replay import CAL
import gzip
from terminal_payment_review import REPORT as REVIEW,cusip_ok
TH='3dd8f97a51de1978d64e4c3fad1a40fbaa10056f0e6986f61bbc563c7fdc91e0'
from label_inputs import H
FILES={
 "BBBYQ": [
  "0001193125-23-115523",
  "886158/000119312523115523/d89202d8k.htm",
  "ae75776c9ff7d76cb2151174501ea3a3654cf486263bac7b80102d04ce9a4da3"
 ],
 "CCMP": [
  "0001140361-22-025276",
  "1102934/000114036122025276/ny20004647x4_8k.htm",
  "cc6ed0bb51c2d3185f3f5ec1bc419a2a6d8a536775d070eda6a6f3c22d8d588d"
 ],
 "CDK": [
  "0001104659-22-077726",
  "1609702/000110465922077726/tm2220236d3_8k.htm",
  "4084918d0d65707e38f033e522022c997f65fcb69cd7d4361bf9d99098d6bcc3"
 ],
 "CERE": [
  "0001193125-24-190764",
  "1805387/000119312524190764/d814318d8k.htm",
  "e0afa8f3605b6222c8d7005801042a6e0a18e29b1a2d495d12d653e9865f7c08",
  "ECA2024-358",
  "886f4e400d1da846bebd11c569c28a3e385f18952ce1af36d0c9c0e898ace2d4"
 ],
 "CHNG": [
  "0001193125-22-256246",
  "1756497/000119312522256246/d403452d8k.htm",
  "c6de6710a32d1f203843f20729f3acec538ee8547695af46c23c3b49175a94b0"
 ],
 "COHR1": [
  "0001104659-22-076572",
  "21510/000110465922076572/tm2220124d1_8k.htm",
  "6cca2aea35805c4d811c2ced28e34a36b61df05b49f90814e238b435239c9af5"
 ],
 "GBT": [
  "0000950157-22-001085",
  "1629137/000095015722001085/form8-k.htm",
  "8accf41292776bb000ecfc0addfc94d2193c69c74e4b8bf317cf7085b5ad62ba"
 ],
 "GWPH": [
  "0001193125-21-151938",
  "1351288/000119312521151938/d362568d8k.htm",
  "4b5e313d3ad7e2e4b8d46721ee4b4d05e09a21f984613b74242ab8163ea64c47",
  "ECA2021-72",
  "59708e38753fd80478f9278a41a5df5d45c2794b9b21db43cedd6b4b96357f74"
 ],
 "ITCI": [
  "0001193125-25-071325",
  "1567514/000119312525071325/d928406d8k.htm",
  "57ca97d2fe300cbe4c3663ae04f305962ceb428e4907e222b9ecda7fcbe0af18",
  "ECA2025-161",
  "d6cf27109f44d3754defcaffe35c8cd1465762561bbf13ebee104933d0146ec4"
 ],
 "NUAN": [
  "0001193125-22-066065",
  "1002517/000119312522066065/d316980d8k.htm",
  "1158f7317ad94cba4c3e716ff0283d622b8de4fe81f39dcfad89dc1bb3647150",
  "ECA2022-42",
  "f8d7669394969c5c6bf1f9b64746f835c6b4a0b570d9da985669232078618654"
 ],
 "PBCT": [
  "0001193125-22-094315",
  "1378946/000119312522094315/d304251d8k.htm",
  "e36c78fd696658a1219adf6ac5f5514b8e95590bcefb6d3882460ff2fd0f4043",
  "ECA2022-56",
  "94b7f1f2148a8abf106ca236eb84b4bd259f0ac3d7929ec18a2465779e531c3e"
 ],
 "RDBX": [
  "0001104659-22-089067",
  "1820201/000110465922089067/tm2223066d1_8k.htm",
  "dda739d211c1fced905e948044f7c70f67307fa116eb51188f1d8d6d7abcea6e",
  "ECA2022-199",
  "89cd97e2b358dba324f1d628ebf6ff7b702fb5fc3a860298707fcf24785cbe84"
 ],
 "SIVBQ": [
  "0001193125-23-076760",
  "719739/000119312523076760/d487549d8k.htm",
  "d725560789b9179d325836a95759f594b847792f58424d0ed0549a9f4901db64"
 ],
 "STMP": [
  "0001140361-21-033695",
  "1082923/000114036121033695/ny20000915x1_8k.htm",
  "ff9228b6d07daaf4516a5b6b31bcb2c7a5168e4ba8a5212412aba7f953063280",
  "ECA2021-211",
  "b3046524fb29ccd062d9c19ce0b3059bca5f7abed583e2c3001edb82685c15f3"
 ],
 "WBA": [
  "0001193125-25-190603",
  "1618921/000119312525190603/d87240d8k.htm",
  "011b7a5d02cf0b77d19a7bbaf8b15fcb1e701c5f567642423712ddab3adb5682",
  "ECA2025-463",
  "302b5788687491fefd73be0f4974e70ea7f14b95ce50ac45580967da2e57341d"
 ],
 "WIRE": [
  "0000850460-24-000070",
  "850460/000085046024000070/wire-20240628.htm",
  "5b009949b3f4c744a6d39716cf48bbe32b5a7eab623f2c4cd1ea9ced198b2554",
  "ECA2024-315",
  "67f49eb490c7b884585b93b1a42078af067508e5cba35a7e3a165c6dffbbed26"
 ]
}
DEST=OUT/'开盘终止与旧样本'
REPORT=DEST/'停牌和股份权利.json'
POLICY=dict(BASE,目标='核对旧样本在末日报价进入或退出是否成立。检查只有一笔或少量成交且沿用前收盘的遗漏，复核遗漏的普通股条款。',
 范围='两组旧归档的23200个键、现版所有代码末端、全部终止观察。按旧样本中末日与开盘重合以及新发现混合股类线索的并集取证。',
 输入='交易所公告、公司原始申报、逐件核对的个股主档、末端复验、历史月末键与可用状态。只投影键及时点、结果缺口，禁止读取收益挑规则。',
 判断规则='保留D003最后有记录的日期。交易所同代码和完整编号公告明确当日停牌且已过最后交易日，另有采集的公司文件核对才隔离该日的常规开盘用途。请求、金额及当日量均不足以证成实际成交。',
 业务边界='只作终止日诊断，禁止删股、填零、把前收盘当开盘、把终止日当必然成交或把条件对价当收益。新限制仅涉及相应证据范围，版本未发布。',
 容差='精确标识符与日期、末两行十进制原值。只比较当前报价口径，标明未复权是否相同。公告与受理按角色分别保存。',
 输出='低变动末价清单、全部旧键交集、重点证据和终止事件影响清单。未改变历史输入。',
 核验依据='逐个定位证券号、末日、公告编号、公司申报、字段、日期和旧键。',
 独立验收='按另一实现重新提取旧样本，不取历史收益。以公告原表和正文分别复算。检验同码不同类、当天申请未执行和无日频退出等反例。')
ARCH={'development':'5eafb44f2c2748306f1ef09246934ce34326487bac741e2393d7c9522629c1c4','holdout':'a996fcd1a57cc5327ea7b9668171175e071f1dda1100f9fa74ad22301f7f1529'}
EVIDENCE={
 'PBCT':('STOCK_FRACTIONAL_CASH','0.118 of a share','receive cash in lieu of fractional shares','prior to the opening of trading on April 4, 2022'),
 'RDBX':('STOCK_CLASS_A','0.087 shares','Company Class A Common Stock','was suspended prior to the opening of NASDAQ on the Closing Date'),
 'WBA':('CASH_AND_DAP','$11.45 in cash','one divested asset proceed right','ceased trading on the Nasdaq effective prior to the opening of trading on August 28, 2025'),
 'SIVBQ':('BANKRUPTCY_CREDIT_EVENT','Chapter 11','event of default'),
 'CHNG':('SUSPENSION_REQUEST','requested that Nasdaq','suspend trading of the Common Stock'),
 'COHR1':('HALT_REQUEST','halt trading of the Coherent Common Stock','prior to the open of trading on July 1, 2022'),
 'WIRE':('SUSPENSION_REQUEST','suspend trading of Encore Common Stock'),
 'BBBYQ':('SUSPENSION_NOTICE','will be suspended at the opening of business on May 3, 2023'),
 'GWPH':('ADS_REVIEW','Company ADSs','May 5, 2021','which suspension was granted'),
 'STMP':('SUSPENSION_REQUEST','prior to the open of trading on October 5, 2021'),
 'CERE':('HALT_REQUEST','morning of August 1, 2024 prior to market open'),
 'ITCI':('HALT_REQUEST','before the opening of trading on April 2, 2025'),
 'CCMP':('SUSPENSION_REQUEST','suspend trading of CMC Common Stock'),
 'CDK':('SUSPENSION_REQUEST','before the opening of trading on July 6, 2022'),
 'NUAN':('HALT_ON_CLOSE_DATE','halted prior to the opening of NASDAQ on the Closing Date'),
 'GBT':('SUSPENSION_REQUEST','suspend trading of GBT Common Stock')}
def init(db):
    q=db.execute;pins={}
    sources(db,pins,[(REVIEW,TH,[('观察诊断','review')]),(ENDS,END_HASH,[('末两行','ends')]),
      (VTIME,VH,[('两版受理原行','rv')]),(NT,NT_H,[('档号联系','pairs')])])
    bind(pins,SET,SET_H)
    for p,h in read(SET)['tickers'].items():bind(pins,Path(p),h)
    db.read_parquet(list(read(SET)['tickers'])).create_view('tk')
    q("""create temp table archive as select split_part(security_id,':',2)::int id,month_end d,historical_ticker,
      entry_utc,exit_utc,outcome_reason,split_part(outcome_reason,':',1) old_reason,
      regexp_extract(filename,'([^/]+)[.]csv$',1) dataset
      from read_csv(?,all_varchar=true,filename=true,nullstr='__NO__')""",
      [[bind(pins,H/(f+'.csv'),h) for f,h in ARCH.items()]])
    q("""create temp table focus as select a.*,r.ticker,r.dt,r.requirement,r.entry,r.exit_day,r.expanded,
       r.eligible,tk.cusips,substring(tk.secfilings,-10) cik from archive a join review r using(id,d)
       join tk on tk.permaticker::int=a.id and tk.ticker=r.ticker and tk."table"='stocks' where r.monthly
        and (r.requirement in ('VERIFY_ENTRY_TRADE','VERIFY_EXIT_TRADE') or r.expanded>0)""")
    targets=q('select distinct ticker,cik,cusips,dt from focus order by ticker').fetchall()
    check(len(targets)==16 and {t[0] for t in targets}==set(FILES)==set(EVIDENCE),'范围')
    docs=[]
    for ticker,cik,cusips,dt in targets:
        ad,rel,dig,*alert=FILES[ticker]
        (stamp,primary),=q("select stamp,primary0 from rv where company=? and batch='latest' and adsh=? and form0='8-K'",[cik,ad]).fetchall()
        check(rel==str(int(cik))+'/'+ad.replace('-','')+'/'+primary,'定位')
        p=ROOT/rel;m=Path(str(p)+'.json')
        bind(pins,p,dig);bind(pins,m,sha(m))
        check(read(m)['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and read(m)['sha256']==dig,'原件')
        raw=clean(p.read_text())
        reason,*phrases=EVIDENCE[ticker]
        positions=[raw.index(pattern) for pattern in phrases]
        code=cusip=last=susp=consideration=None;halted=False
        if alert:
            code,h=alert;f=O/'01_原始数据源/交易所官方数据'/(code+'.html')
            bind(pins,f,h);bind(pins,f.with_suffix('.json'),sha(f.with_suffix('.json')))
            meta=read(f.with_suffix('.json'))
            check(meta['sha256']==h and meta['url']=='https://www.nasdaqtrader.com/TraderNews.aspx?id='+code,'公告')
            s=clean(f.read_text())
            (cusip,day,stop,consideration),=re.findall(
                r'CUSIP#: (\w+) Symbol: '+ticker+r' Last Trading Date: (.+?) Marketplace Effective Date for Suspension: (.+?) Merger Consideration: (.+?)(?: Company Name/Issue:| Email Alert Subscriptions:)',s)
            check(cusip_ok(cusip) and cusip in cusips.split(),'股类')
            last,susp=[str(datetime.strptime(z,'%B %d, %Y').date()) for z in (day,stop)]
            date=datetime.fromisoformat(dt)
            halted=last<dt<susp and bool(re.search(r'remain halted on the day of closing \('+date.strftime('%B ')+str(date.day)+r'(?:st|nd|rd|th)?(?:, '+dt[:4]+r')?\)',s,re.I))
            check(last==dt or halted,'停牌日证据')
        docs.append([ticker,dt,ad,stamp,rel,reason,json.dumps(positions),code,cusip,last,susp,consideration,halted])
    create(db,'evidence','ticker varchar,dt varchar,adsh varchar,accepted0 varchar,original varchar,claim0 varchar,offsets0 varchar,alert_code varchar,cusip varchar,last0 varchar,suspend0 varchar,terms varchar,halted boolean',docs)
    return pins
def assess(db):
    q=db.execute
    facts=lambda s:[list(x) for x in q(s).fetchall()]
    check(facts('select count(*),count(distinct(id,d)),countif(old_reason=\'\') from archive')==[[23200,23200,23028]],'样本')
    q("""create temp table price0 as with v as (select ticker,line0,pos,date,open::decimal(32,14) op,high::decimal(32,14) hi,
      low::decimal(32,14) lo,close::decimal(32,14) cl,volume::decimal(32,14) vol,closeunadj::decimal(32,14) rawcl from ends)
      select x.ticker,x.date dt,x.line0,y.date prior_day,y.line0 prior_line,
       case when y.date is null then 'ONE_ROW'
        when x.hi=x.lo and x.op=x.cl and x.hi=x.cl and x.cl=y.cl and x.vol>0 then 'POSITIVE_FLAT'
        when x.hi=x.lo and x.op=x.cl and x.hi=x.cl and x.cl=y.cl and x.vol=0 then 'ZERO_FLAT'
        else 'CONTROL' end mode0,
       x.rawcl=y.rawcl raw_repeat,x.vol=y.vol volume_repeat,x.vol<y.vol reduced_volume,false eligible
       from v x left join v y on y.ticker=x.ticker and y.pos=1 where x.pos=0""")
    q("""create temp table linked as select r.id,r.d,r.monthly,r.ticker,r.dt,r.entry,r.exit_day,r.requirement,r.payment_review,r.adjustment,
       a.dataset,a.old_reason,p.mode0,p.line0,p.prior_day,p.prior_line,p.raw_repeat,p.volume_repeat,p.reduced_volume,
       v.alert_code,v.adsh,v.claim0,v.last0,v.suspend0,v.halted,
       case when v.halted then 'HALTED_NO_REGULAR_OPEN'
         when v.last0 is not null then 'DATE_ALIGNED_ONLY'
         when v.claim0='ADS_REVIEW' then 'CLASS_CHECK'
         when v.claim0='BANKRUPTCY_CREDIT_EVENT' then 'VENUE_AND_IDENTITY'
         when p.mode0='POSITIVE_FLAT' then 'CHECK_TRADE'
         when p.mode0='ZERO_FLAT' then 'ZERO_VOLUME' else 'NO_CONCLUSION' end verdict,
       coalesce(r.dt<=coalesce(r.exit_day,r.entry),false) within0,
       coalesce(v.halted and r.dt=r.entry,false) exclude_regular_entry,
       coalesce(v.halted and r.dt=r.exit_day,false) exclude_regular_exit,false eligible
       from review r left join archive a on r.monthly and a.id=r.id and a.d=r.d
        left join price0 p on p.ticker=r.ticker and p.dt=r.dt
        left join evidence v on v.ticker=r.ticker and v.dt=r.dt and exists
          (select 1 from focus z where z.ticker=v.ticker and z.id=r.id)""")
    check(facts("""select count(*),count(distinct(id,d,monthly)),countif(dataset is not null),
       countif(old_reason=''),countif(dataset is not null and repeated_end) from linked join review using(id,d,monthly)""")==[[7876,7876,118,0,0]],'旧样本对照')
    check(facts("""select count(*),countif(halted),count(alert_code),countif(alert_code is not null and last0=dt) from evidence""")==[[16,3,9,6]],'停牌')
    check(facts("""select count(*) from linked where halted and (not raw_repeat or mode0<>'POSITIVE_FLAT')""")==[[0]],'终止行情')
    return dict(screens=facts("select mode0,count(*),countif(raw_repeat),countif(volume_repeat) from price0 group by 1 order by 1"),
       archive=facts("""select dataset,old_reason,count(*),countif(mode0='POSITIVE_FLAT' and within0),countif(halted),countif(exclude_regular_entry)
            from linked where dataset is not null group by 1,2 order by 1,2"""),
       findings=facts("""select verdict,count(*),count(distinct id),countif(within0),countif(within0 and not adjustment),
        countif(exclude_regular_entry),countif(exclude_regular_exit) from linked group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("原始证据","evidence","ticker"),("原样本定位","focus","id,d"),("末价对照","price0","ticker"),("传导结果","linked","id,d,monthly")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
