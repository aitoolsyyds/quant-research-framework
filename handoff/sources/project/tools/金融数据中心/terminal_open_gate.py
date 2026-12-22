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
from terminal_archive import REPORT as ARC,ARCH
AH='a93cc1185563543cdf68528fde85c075713aa58059ccff6d79b7d51505732753'

DEST=OUT/'终止用途复查'
REPORT=DEST/'开盘例外与窗口.json'
POLICY=dict(BASE,目标='将有当日停牌证据的日期从可使用的常规开盘口径隔离。核实报告范围，修正仅按股票号匹配窗口之外的尾端事件。',
 范围='全部21,092代码和历史窗口。独立回查两份旧归档，3处停牌及已复核其他证券类别。不放行任何未经独立核实的开盘或支付。',
 输入='实际报价原行、事件时间、交易所原表、历史归档状态及已有终止证据。',
 判断规则='仅限制同一证券和当日的常规交易开盘，限窗口内的受影响角色。无证、档案调整和报价相同均不得推断停牌。空白意味着未提供结论。',
 业务边界='样本不删除，不推定停牌期间任何场外或特殊交易是否存在。研究特征不得获得事后标签。不回写历史正式结果。',
 核验依据='两种方式验证停牌日和原始证券识别号、对价原文、调整日与归档键。独立比对全部同价筛查及未触发对照。',
 输出='逐观测状态、停牌日证据、实际旧样本原行号、例外操作及原控制对照。',
 独立验收='先在事后收益路径验证，原截止前查询不得出现终止标签。反例含缺证券、未到终止日、普通股与权证分离。')
HALTS={
 'PBCT':('2022-04-01','2022-04-04','2022-04-05','April 4th','712704105','prior to the opening of trading on April 4, 2022','0.118 of a share','.118 of a share'),
 'RDBX':('2022-08-10','2022-08-11','2022-08-12','August 11th','75724T103','was suspended prior to the opening of NASDAQ on the Closing Date','0.087 shares','.087 of a share'),
 'WIRE':('2024-07-01','2024-07-02','2024-07-03','July 2nd, 2024','292562105','ceased being traded prior to the opening of the market on July 2, 2024','$290.00 in cash','$290.00')}
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(ARC,AH,[('传导结果','ch'),('末价对照','pc'),('原始证据','ev'),('原样本定位','foc')]),
      (REVIEW,TH,[('观察诊断','rev')]),(ENDS,END_HASH,[('末两行','ends')]),(LAB,LH,[('端点核查','labs')])])
    for k,h in read(ARC)['source'].items():bind(pins,Path(k),h)
    seen=set();old=[]
    for name,h in ARCH.items():
        p=H/(name+'.csv');bind(pins,p,h)
        with p.open(encoding='utf-8-sig',newline='') as f:
            for j,r in enumerate(csv.DictReader(f),2):
                key=int(r['security_id'].split(':')[1]),r['month_end']
                check(key not in seen,'跨样本键');seen.add(key)
                old.append([*key,name,j,r['historical_ticker'],r['outcome_reason'].split(':')[0],r['entry_utc'][:10],r['exit_utc'][:10]])
    create(db,'old','id int,d varchar,dataset varchar,archive_row int,archive_ticker varchar,orig varchar,entry varchar,exit_day varchar',old)
    pairs=defaultdict(dict)
    for sym,date,line,op,high,low,cl,volume in q('select ticker,date,line0,open,high,low,close,volume from ends').fetchall():
        pairs[sym][date]=[line,*map(Decimal,(op,high,low,cl,volume))]
    verified=[]
    for ticker,days in pairs.items():
        dt=max(days);r=days[dt]
        if len(days)==1:tag='ONE_ROW'
        else:
            prices={*r[1:5],days[min(days)][4]}
            tag='CONTROL' if len(prices)>1 else 'POSITIVE_FLAT' if r[5]>0 else 'ZERO_FLAT'
        verified.append([ticker,dt,r[0],tag])
    create(db,'census','ticker varchar,dt varchar,line0 bigint,mode0 varchar',verified)
    for ticker,day,rel,code,cusip,last,susp,terms,halted in q("select ticker,dt,original,alert_code,cusip,last0,suspend0,terms,halted from ev where alert_code is not null").fetchall():
        p=O/'01_原始数据源/交易所官方数据'/(code+'.html')
        page=p.read_text();issuer=clean((ROOT/rel).read_text())
        cells=[clean(x) for x in re.findall('(?is)<td[^>]*>(.*?)</td>',page)]
        cells=[v for v in cells if v]
        i=cells.index(cusip)
        check(cells[i+1]==ticker and cusip_ok(cusip),'证券')
        check([str(datetime.strptime(v,'%B %d, %Y').date()) for v in cells[i+2:i+4]]==[last,susp] and cells[i+4]==terms,'公告逐行')
        check(halted==(ticker in HALTS),'停牌范围')
        if halted:
            a,b,c,closing,identifier,event,primary,secondary=HALTS[ticker]
            check((last,day,susp,cusip)==(a,b,c,identifier) and 'remain halted on the day of closing ('+closing+')' in clean(page),'核日')
            check(event in issuer and primary in issuer and secondary in terms,'公告与申报')
        if ticker=='WBA':
            check('one divested asset proceed right' in issuer and 'non-transferable divested asset proceed' in terms,'带条件权益')
    return pins
def assess(db):
    q=db.execute
    facts=lambda s:[list(x) for x in q(s).fetchall()]
    check(facts('select count(*) from census join pc using(ticker,dt,line0,mode0)')==[[21092]],'末段对照')
    check(facts('select count(*) from old join labs using(id,d,entry,exit_day) where monthly')==[[23200]],'归档')
    q("""create temp table final0 as select r.id,r.d,r.monthly,r.entry,r.exit_day,r.adjustment,r.requirement,
        r.action_hint,r.payment_review,r.need_settlement_review,r.route0,r.expanded,r.eligible,
        r.confirmed_payment,r.ticker,o.dataset,o.archive_row,o.archive_ticker,o.orig,
        c.within0,case when c.within0 then c.dt end terminal_date,
        case when c.within0 then c.mode0 end quote_check,
        case when c.within0 then c.verdict end verdict,
        case when c.within0 then r.repeated_end end repeat_check,
        case when c.within0 then r.alert end redemption_notice,
        case when c.within0 then r.risk end risk,
        case when c.within0 then r.estimate end estimate_per_share,
        e.alert_code as merger_notice,e.adsh,e.claim0,
        e.last0 exchange_last,e.suspend0 suspension_date,e.terms,
        c.exclude_regular_entry,c.exclude_regular_exit,
        case when c.exclude_regular_entry then 'NO_REGULAR_ENTRY'
             when c.exclude_regular_exit then 'NO_REGULAR_EXIT'
             when c.within0 and c.halted then 'NO_REGULAR_TRADE_ON_TERMINAL_DATE'
             when r.risk in ('D','E') and r.dt=r.entry and c.within0 then 'UNCONFIRMED_ENTRY'
             else 'UNRESOLVED' end restriction
        from rev r join ch c using(id,d,monthly)
        left join old o on r.monthly and r.id=o.id and r.d=o.d
        left join ev e on c.within0 and c.ticker=e.ticker and c.dt=e.dt and c.adsh=e.adsh""")
    check(facts("""select count(*),count(distinct(id,d,monthly)),count(archive_row),countif(orig=''),
       count(confirmed_payment),countif(eligible),countif(exclude_regular_entry),countif(exclude_regular_exit),
       countif(verdict='HALTED_NO_REGULAR_OPEN') from final0""")==[[7876,7876,118,0,0,0,5,0,10]],'边界')
    check(not facts("""select * from final0 where not within0 and (terminal_date is not null or quote_check is not null
       or adsh is not null or redemption_notice is not null or risk is not null or restriction<>'UNRESOLVED') limit 1"""),'跨窗')
    check(facts("""select count(*),countif(quote_check='POSITIVE_FLAT'),countif(exclude_regular_entry),countif(expanded>0),
        countif(requirement in ('VERIFY_ENTRY_TRADE','VERIFY_EXIT_TRADE')),
        countif(expanded>0 and requirement in ('VERIFY_ENTRY_TRADE','VERIFY_EXIT_TRADE'))
       from final0 where archive_row is not null and (requirement in ('VERIFY_ENTRY_TRADE','VERIFY_EXIT_TRADE') or expanded>0)""")==[[16,5,2,4,13,1]],'代表性覆盖')
    q("""create temp table exception0 as select distinct r.id,r.ticker,r.terminal_date,r.exchange_last,r.suspension_date,
       r.merger_notice,r.adsh,r.claim0,pc.line0,pc.prior_line,false regular_open_allowed,false eligible
       from final0 r join pc on r.ticker=pc.ticker and r.terminal_date=pc.dt where verdict='HALTED_NO_REGULAR_OPEN'""")
    check(facts("select count(*) from exception0")==[[3]],'日期去重')
    return dict(boundary=facts("""select restriction,count(*),count(archive_row),countif(monthly)
        from final0 group by 1 order by 1"""),old=facts("""select dataset,count(*),countif(quote_check='POSITIVE_FLAT'),
        countif(payment_review),countif(expanded>0),countif(orig='') from final0 where dataset is not null group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("窗口限制","final0","id,d,monthly"),("常规开盘例外","exception0","id,terminal_date")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
