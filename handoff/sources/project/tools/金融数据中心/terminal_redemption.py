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
from research_delivery_check import raw
from label_inputs import STATES
DEST=OUT/'退市日期和赎回权'
REPORT=DEST/'交易所及窗口复核.json'
POLICY=dict(BASE,目标='把交易所公告、发行人文件的复核与已核末段异常传导到完整收益观察范围，分开最后交易日、赎回条件、实际成交及支付。',
 范围='全部历史收益观察，完整终止事件表和未映射记录。末端异常中实际命中旧决策且没有旧调整的两个案例，按发行人组别检查普通股、单位和权证。',
 输入='冻结行情末端全量复核、终止事件原表、历史观察与开盘、两家交易所公告编号、公司原件及附件、已验证证券主档。',
 判断规则='按历史观察键与永久身份匹配。重现首尾边界，分别列示进入、退出及其间的风险。以CUSIP和类别核对当年证券，保留其他类别为对照。发行人请求、明确实际声明与交易所通知分列。',
 容差='日期和证券精确。金额保留原始小数和估算语义，不计作已支付。不同来源复述同一新闻稿不重复计证。',
 核验依据='主档原始行、申报号、附件、通知的每个代码和识别号及原始时间、窗口起止、旧键状态。字段不自动覆盖。',
 输出='仅在收益观察目录保留全量命中清单、无主档样本、市场及赎回证据。回查是否阻止使用特定开盘，不作训练输入。',
 业务边界='保留所有历史样本。本轮不认定成交或实际到账。D无交易证据、E实际终止日有冲突。日频不假设持有期。',
 独立验收='另一实现从原始日历、历史观察、原始股票包末端和逐项公告验证。检查误把权证识别为普通股、错误时间和未来信息。')
NEWS={
 'ECA2023-258':('1875943/000156459023006982','vmga-8k_20230504.htm','vmga-ex991_48.htm',
 '1870ba972981c45a919474dc31a464329627d79de4d5e16cacbc866919059212','f72b45af308491c3c49a1f5ce6a0828a6b4aab07f38a174e2410b3aeb2ce5de0'),
 'ECA2024-392':('1828248/000110465924090907','tm2422024d1_8k.htm','tm2422024d1_ex99-1.htm',
 '4c16548adf5d4a275c15d08bb24cc452ccb2e43d3adac7e1001bf820ad0970ad','62ab581b5010cbcdd20f74dac78a79d1ee74f5bc0b42084db7a9c586138743a2')}
def parse(code,info,pins):
    folder,main,exhibit,nh,eh=info
    official=O/'01_原始数据源/交易所官方数据'/(code+'.html')
    master=ROOT/folder/main;annex=ROOT/folder/exhibit
    for p,h,url in [(official,nh,'https://www.nasdaqtrader.com/TraderNews.aspx?id='+code),
          (master,read(EXIT)['source'][str(master)],'https://www.sec.gov/Archives/edgar/data/'+folder+'/'+main),
          (annex,eh,'https://www.sec.gov/Archives/edgar/data/'+folder+'/'+exhibit)]:
        bind(pins,p,h)
        m=p.with_suffix('.json') if p==official else Path(str(p)+'.json')
        bind(pins,m,sha(m));r=read(m)
        check(r['url']==url and r['sha256']==h,'原件网址')
    check(exhibit in re.findall(r'(?i)href="([^"]+)"',master.read_text()),'附件来源')
    t=clean(annex.read_text())
    amount,=re.findall(r'per-share redemption price.{0,60}?approximately \$(\d+\.\d\d)',t,re.I)
    check('will be deemed cancelled' in t,'不延续')
    issuer,acc=folder.split('/')
    ad=acc[:10]+'-'+acc[10:12]+'-'+acc[12:]
    text=clean(official.read_text())
    items=text.split('Company Name & Issue Type: ')[1:]
    check(len(items)==3,'三个独立类别')
    for item in items:
        desc,cusip,sym,last,susp,condition=re.fullmatch(r'(.+?) CUSIP#: (\w+) Symbol: (\w+) Last Trading Date: (.+?) Marketplace Effective Date for Suspension: (.+?) Redemption rate: (.+)',item.split(' Email Alert Subscriptions')[0].strip()).groups()
        day=lambda s:datetime.strptime(s,'%B %d, %Y').date().isoformat()
        if desc.endswith('Warrant'):
            kind='WARRANT';check('expire worthless' in condition,'权证');value=None
        else:
            kind='COMMON' if desc.endswith('Class A Common Stock') else 'UNIT'
            check((kind=='COMMON' or desc.endswith(' Unit')) and condition=='Approximately $'+amount+' per Class A Common Stock','按普通股估算')
            value=amount
        yield [code,ad,issuer.zfill(10),sym,cusip,kind,desc,day(last),day(susp),value,condition]
def init(db):
    q=db.execute;pins={}
    sources(db,pins,[(EXIT,XH,[('末端冲突','risk')]),(REPLAY,RP_HASH,[('双向对照','ends')]),
        (LAB,LH,[('端点核查','labs')]),(VTIME,VH,[('两版受理原行','rv')])])
    bind(pins,LT,LT_H);bind(pins,SET,SET_H);bind(pins,SP,SP_H)
    bind(pins,SNAP,'de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df')
    terminal=read(LT);bind(pins,LP,terminal['source'])
    bind(pins,LI,read(LP)['binding'])
    doc,cfg,files=check_source()
    for p,h in cfg['inputs'].items():bind(pins,Path(p),h)
    for y,h in doc['parts'].items():
        f=LI.parent/y/'回执.json';bind(pins,f,h);bind(pins,f.parent/'输入状态.parquet',read(f)['digest'])
    db.read_parquet(files,hive_partitioning=False).create_view('orig')
    bind(pins,Path(terminal['originals']['tickers']['path']),terminal['originals']['tickers']['digest'])
    registry=[[j,int(r['permaticker']),r['ticker'],r['cusips'],r['secfilings'].split('CIK=')[-1],r['category']]
              for j,r in enumerate(raw('tickers'),2) if r['table']=='stocks']
    create(db,'reg','line0 bigint,id int,ticker varchar,cusips varchar,cik varchar,category varchar',registry)
    create(db,'ann','alert varchar,adsh varchar,company varchar,sym varchar,cusip varchar,kind varchar,description varchar,last0 varchar,suspend0 varchar,estimate varchar,terms varchar',
           [v for k,x in NEWS.items() for v in parse(k,x,pins)])
    create(db,'prior','monthly boolean,d varchar,id int,ticker varchar,entry varchar,bound varchar,dt varchar,enter_state int,exit_state int,boundary varchar,kind varchar,liquidation boolean',
         [[x[0]=='month',x[1],int(x[2].split(':')[1]),*x[3:11],any(a[1]=='bankruptcyliquidation' for a in x[11])] for x in terminal['rows']])
    check(all(x[12] is None for x in terminal['rows']),'旧证据')
    create(db,'cal0','d varchar,entry varchar,exit_day varchar',[[d,start[:10],stop[:10] if stop else None] for d,_,start,stop in doc['dates']])
    return pins
def assess(db):
    q=db.execute
    facts=lambda s:[list(r) for r in q(s).fetchall()]
    q("""create temp table rights0 as select n.*,r.id,r.line0,r.category,rv.stamp as issuer_index_at,
         risk.issue,risk.risk,cast(null as varchar) confirmed_payment,false eligible
         from ann n left join reg r on r.cusips=n.cusip and n.sym=r.ticker and n.company=r.cik
         join rv on n.adsh=rv.adsh and n.company=rv.company and rv.batch='latest'
         left join risk on r.id=risk.id and risk.dt=n.last0 and risk.ticker=n.sym and n.kind='COMMON'""")
    check(facts("select count(*),count(id),count(risk),count(confirmed_payment) from rights0")==[[6,4,2,0]],'主档')
    q("""create temp table x0 as select split_part(o.security_id,':',2)::int id,o.d,o.monthly,c.entry,
      if(o.monthly,c.exit_day,c.entry) bound,o.enter_state,o.exit_state,o.pre,o.flags
      from orig o join cal0 c using(d)""")
    check(facts('select count(*),count(distinct (id,d,monthly)) from x0')==[[7612689,7612689]],'全量')
    check(not facts("""select 1 from x0 full join labs using(id,d,monthly) where
       x0.entry is distinct from labs.entry or (x0.monthly and bound is distinct from labs.exit_day)
        or x0.enter_state is distinct from labs.enter_state or x0.exit_state is distinct from labs.exit_state
        or (not labs.monthly and labs.exit_day is not null) limit 1"""),'时钟')
    q("""create temp table traced as select x0.*,r.ticker,e.dt,e.reason,e.line0 quote_line,
       case when e.dt is null then 'NO_MASTER' when e.dt=d then 'OBSERVATION_DAY'
       when e.dt<entry then 'BEFORE_ENTRY' when e.dt=entry then 'ENTRY_DAY' when e.dt=bound then 'EXIT_DAY'
       when e.dt<bound then 'IN_WINDOW' else 'EVENT_NO_FINAL_QUOTE_IN_RANGE' end boundary
       from x0 left join reg r using(id) left join ends e using(ticker)
       where e.dt is null or e.dt<=bound or (pre|flags)&3<>0 or enter_state in (1,5) or exit_state in (1,5)""")
    check(facts('select count(*),countif(dt is null),countif(dt<d) from traced')==[[7876,8,0]],'终止范围')
    for left,right in [('prior','traced'),('traced','prior')]:
        cols='monthly,d,id,ticker,entry,bound,dt,enter_state,exit_state,boundary'
        check(not facts(f'select {cols} from {left} where dt is not null except all select {cols} from {right} where dt is not null limit 1'),'旧复核')
    q("""create temp table detail as select t.*,p.kind as action_hint,p.liquidation,
        r.alert,r.cusip,r.issue,r.risk,r.last0,r.suspend0,r.estimate,r.issuer_index_at,
        z.adjustment as same_observation_adjusted,
        t.reason in ('IDENTICAL','NARROWED','OTHER_RANGE') and t.dt<=t.bound repeated_end,
        t.dt=t.entry suspicious_entry_day,t.monthly and t.dt=t.bound terminal_exit,
        t.monthly and t.entry<=t.dt and t.dt<t.bound payment_review,
        false eligible,cast(null as varchar) confirmed_payment
        from traced t left join prior p using(id,d,monthly)
        left join rights0 r on t.id=r.id and t.dt=r.last0 and r.kind='COMMON'
        left join risk z on t.id=z.id and t.d=z.d and t.monthly=z.monthly""")
    check(facts("""select count(*),countif(repeated_end),countif(alert is not null),countif(payment_review),
       countif(alert is not null and suspicious_entry_day),countif(alert is not null and payment_review) from detail""")==[[7876,16,6,2033,2,2]],'重叠')
    return dict(all_keys=7612689,matched=facts("""select boundary,monthly,count(*),countif(repeated_end),count(alert),
       countif(liquidation) from detail group by 1,2 order by 1,2"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("终止观察","detail","id,d,monthly"),("交易所证券","rights0","alert,sym")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
