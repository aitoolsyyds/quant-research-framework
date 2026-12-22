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
DEST=OUT/'终止观察独立复验'
REPORT=DEST/'终止事件逐键诊断.json'
POLICY=dict(BASE,目标='交叉检查末端事件对收益的影响，优先处理没有资格调整、开盘形式正常却终止的观察，完整保留对照。',
 范围='日月历史标签、全部终止观察及缺主档键。用原交易日历和原始25-NSE全量反向验证。另对两项普通股、两份单位和两份权证明确证据层级。',
 输入='旧标签时钟、全部终止事件、历史调整候选、原交易日历、原XML、通知原件及精确证券主档。',
 判断规则='观察之后第二个交易日开盘进入，月末第22个开盘退出。最后报价仅定位。反查全部通知，区分单类、混合、未单列普通股。匹配同档不代表权益确认。',
 容差='原代码、窗口、CUSIP与类别逐项相同。日期含首尾。估值仅保留文字，实际支付仍须独立凭据。',
 输出='保留每个键的时间位置、开盘和权益状态、单项风险、未补足原因、事件反查位置和对照覆盖。',
 业务边界='仅限事后标签诊断。没有假定持有或计算收益。不能据此删除原持仓、把预期金额当成交或延续报价。',
 核验依据='原始XML、证券末端、开盘位置、证券编号校验位、年度覆盖、重复和隔离反例。',
 独立验收='字符串解析原始公告和XML。按原交易日历反推，另一方法从原始历史日期正推。检查未触发对照和身份边界。')
def cusip_ok(s):
    if not re.fullmatch(r'[0-9A-Z]{8}[0-9]',s):return False
    return sum(sum(map(int,str(int(x,36)*(i%2+1)))) for i,x in enumerate(s))%10==0
def read_instrument(s):
    words=re.findall(r'[a-z]+',s.lower())
    words=words[:next((i for i,w in enumerate(words) if w in {'consisting','representing','convertible','exercisable'}),len(words))]
    terms=[a+' '+b for a,b in zip(words,words[1:]) if (a,b) in {('common','stock'),('common','share'),('common','shares'),('ordinary','share'),('ordinary','shares')}]
    if not terms:return 'NO_EXPLICIT_COMMON'
    if len(terms)>1:return 'MULTIPLE_SHARE_TITLES'
    if any(w.rstrip('s') in {'warrant','unit','preferred','right','depositary','note','bond'} for w in words):return 'MIXED_EXPLICIT_COMMON'
    return 'SHARE_TITLE'
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(REDEMPTION,RD_H,[('交易所证券','rights0'),('终止观察','terms')]),
          (NT,NT_H,[('撤回原件','notes'),('窗口清单','span'),('事件清单','events'),('档号联系','map0'),('所有申报','f')]),
          (LAB,LH,[('端点核查','labs')]),(AN,ANH,[('观察定位','ar')]),(REPLAY,RP_HASH,[('双向对照','ends')])])
    for parent in [NT,REDEMPTION]:
        for k,h in read(parent)['source'].items():bind(pins,Path(k),h)
    for p,h in read(SET)['tickers'].items():bind(pins,Path(p),h)
    db.read_parquet(list(read(SET)['tickers']),hive_partitioning=False).create_view('tickers0')
    rm,=[k for k in pins if k.endswith('/removal.parquet')]
    db.read_parquet(rm).create_view('rem')
    bind(pins,CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14')
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f)]
    check(days==sorted(set(days)),'日历')
    create(db,'clocks','d varchar,entry varchar,exit0 varchar',[[d,days[i+2],days[i+22]] for i,d in enumerate(days) if '2015'<=d[:4]<='2025'])
    for code,info in NEWS.items():
        p=O/'01_原始数据源/交易所官方数据'/(code+'.html')
        page=p.read_text()
        rows=re.findall(r'(?is)<th\b[^>]*>\s*<strong>([^<]+)</strong>\s*</th>\s*<td[^>]*>(.*?)</td>',page)
        rows=[(html.unescape(k).strip(),clean(v)) for k,v in rows]
        instruments=[r[1] for r in rows if r[0]=='Symbol:']
        check(len(set(instruments))==len(instruments)==3,'公告行数')
        for sym,cusip,last,susp,amount,kind,desc in q('select sym,cusip,last0,suspend0,estimate,kind,description from rights0 where alert=?',[code]).fetchall():
            pos=rows.index(('Symbol:',sym))
            sec=rows[pos-2:pos+4]
            check(sec[0][1]==desc and sec[1][1]==cusip and cusip_ok(cusip),'识别号')
            check([str(datetime.strptime(x[1],'%B %d, %Y').date()) for x in sec[3:5]]==[last,susp],'日期')
            check((amount is None and kind=='WARRANT' and 'expire worthless' in sec[5][1]) or
                (amount and 'Approximately $'+amount+' per Class A Common Stock' in sec[5][1]),'预期')
            check(not cusip_ok(cusip[:-1]+str((int(cusip[-1])+1)%10)),'识别号反例')
    recs=[]
    for accession,source,digest in q("select distinct accession,source,source_hash from notes order by accession").fetchall():
        p=BRANCH/source;bind(pins,p,digest)
        s=p.read_text()
        def val(field,body=s):
            v,=re.findall('<'+field+'>(.*?)</'+field+'>',body,re.S)
            return ' '.join(html.unescape(v).split())
        issuer=val('issuer');title=val('descriptionClassSecurity')
        recs.append([accession,val('cik',issuer),val('fileNumber',issuer),title,read_instrument(title)])
    create(db,'back','accession varchar,issuer varchar,number0 varchar,title varchar,product varchar',recs)
    return pins
def assess(db):
    q=db.execute
    facts=lambda s:[list(x) for x in q(s).fetchall()]
    check(facts("""select count(*) from rights0 r join tickers0 t on r.cusip=t.cusips and r.sym=t.ticker
      where t."table"='stocks' and r.id=t.permaticker::int and r.kind<>'WARRANT'""")==[[4]],'精确识别号')
    check(facts("select count(*) from notes join back using(accession,issuer,number0,title,product)")==[[1628]],'工具解析')
    q("""create temp table alt as select e.id,e.dt,r.accession,r.issuer_file_number number0
       from events e join rem r on e.cik=r.issuer_cik and e.dt::date between r.filing_date::date-45 and r.filing_date::date+14""")
    q("""create temp table matched as select i.*,f.adsh from alt i left join f
      on i.id=f.id and i.dt=f.dt and i.number0=f.number0 and f.number0<>''""")
    for x,y in [('map0','matched'),('matched','map0')]:
        cols='id,dt,accession,number0,adsh'
        check(not facts(f"select {cols} from {x} except all select {cols} from {y} limit 1"),'原始反查')
    q("""create temp table rebuilt as select l.id,l.d,l.monthly,l.entry,l.exit_day,
      r.ticker,e.dt,case when r.ticker is null then 'NO_MASTER' when e.dt=l.d then 'OBSERVATION_DAY'
       when e.dt<l.entry then 'BEFORE_ENTRY' when e.dt=l.entry then 'ENTRY_DAY' when e.dt=l.exit_day then 'EXIT_DAY'
       when e.dt<l.exit_day then 'IN_WINDOW' else 'EVENT_NO_FINAL_QUOTE_IN_RANGE' end boundary,
       e.reason,l.enter_state,l.exit_state,l.start_check,l.end_check,c.entry derived,c.exit0 calendar_exit
       from labs l join clocks c using(d)
       left join tickers0 r on r."table"='stocks' and l.id=r.permaticker::int
       left join ends e using(ticker)
       where r.ticker is null or e.dt<=if(l.monthly,c.exit0,c.entry) or (l.pre|l.flags)&3<>0""")
    check(facts("""select count(*),countif(derived<>entry),countif(monthly and calendar_exit<>exit_day),countif(not monthly and exit_day is not null)
       from rebuilt""")==[[7876,0,0,0]],'重建')
    check(not facts("""select id,d,monthly,ticker,dt,boundary,entry,enter_state,exit_state from rebuilt except all
      select id,d,monthly,ticker,dt,boundary,entry,enter_state,exit_state from terms limit 1"""),'原始终止')
    q("""create temp table review as select r.* exclude(derived,calendar_exit),a.asof_day,a.adjustment,
      t.liquidation,t.action_hint,t.repeated_end,t.payment_review,s.route0,s.equity_title,s.expanded,s.add_deal,s.add_listing,
      t.alert,t.cusip,t.issue,t.risk,t.last0,t.suspend0,t.estimate,t.issuer_index_at,t.confirmed_payment,
      case when r.ticker is null then 'MISSING_MASTER'
           when r.boundary in ('OBSERVATION_DAY','BEFORE_ENTRY') then 'ENDED_BEFORE_ENTRY'
           when r.boundary='ENTRY_DAY' then 'VERIFY_ENTRY_TRADE'
           when r.boundary='EXIT_DAY' then 'VERIFY_EXIT_TRADE'
           when r.boundary='IN_WINDOW' then 'VERIFY_SETTLEMENT'
           else 'REVIEW_EVENT' end requirement,
      r.enter_state=0 and not a.adjustment and t.payment_review need_settlement_review,false eligible
      from rebuilt r join terms t using(id,d,monthly) join ar a using(id,d,monthly)
      left join span s on r.monthly and (r.id,r.d,r.dt)=(s.id,s.d,s.dt) where not a.outside0""")
    check(facts("""select count(*),count(distinct(id,d,monthly)),countif(payment_review),count(route0),
      count(confirmed_payment),countif(repeated_end and adjustment),countif(repeated_end and not adjustment),
      countif(alert is not null and adjustment),countif(eligible) from review""")==[[7876,7876,2033,2033,0,10,6,0,0]],'窗口资格')
    return dict(links=facts("""select requirement,monthly,count(*),countif(adjustment),countif(enter_state=0),countif(repeated_end),
          countif(need_settlement_review),countif(need_settlement_review and expanded>0),countif(need_settlement_review and liquidation)
          from review group by 1,2 order by 1,2"""),
        notice=facts("""select count(*),count(distinct id),countif(expanded>0),count(distinct id) filter(where expanded>0),
          countif(need_settlement_review),countif(need_settlement_review and add_deal>0),
          countif(need_settlement_review and add_listing>0) from review where payment_review"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("观察诊断","review","id,d,monthly"),("通知复核","back","accession")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
