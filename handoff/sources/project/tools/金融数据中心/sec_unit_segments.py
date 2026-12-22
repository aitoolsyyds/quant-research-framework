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
from sec_unit_batch import REPORT as B,SLAC,WIN,receipt,NAMES,CHAIN
from sec_units_review import REPORT as REVIEW,table,norm
from sec_unit_history import ROOT,PACKAGE,RECEIPT,lookup,Text,RAW,CAL,ET
from research_same_day import inputs
from research_span import STOCKS,PINS
from research_delivery_check import raw
from datetime import timedelta
from collections import Counter
import csv,gzip
DEST=OUT/'三种组合单位'
REPORT=DEST/'历史资格与价格边界.json'
POLICY=dict(BASE,目标='用申报和外部季度清单确认 PCTTU、AIMAU、AIMBU 三个被普通股主档漏标的组合单位。独立核对前后证券代码和相应价格边界。',
 范围='30包中漏标用途最多的两主体及其同主体证券。历史区间仅限已证明的具体单位代码，不延伸到前身、普通股或场外市场。',
 输入='SEC注册、年报、事件和退市文件，股类申报、交易日历、主档代码、季度清单、行情和旧观察键。',
 判断规则='上市和拆分由原件定位，季度类别与具体编号对照，旧判定日对应有效代码；交易所停牌与摘牌分开。原始行情缺行只标待核，不能推测成交或填补。',
 输出='三段独立资格更正、逐日行情、季度交叉核对、原用途和复验并集、受影响横截面。旧版本不动。',
 业务边界='仅历史证券类型复核。事后文件不参与任何当日信号。首次到达、实际可交易和当日成交量区分。复验列出对应两项信号与收益标签依赖。',
 独立验收='逐日生成应有键，按原始标识与交易日逐键核对，单独核对同主体普通股和同编号先前代码，全量比对528份旧范围与受影响用途。')
SPEC=[(634191,'PCTTU','0001830033','2021-03-18','2021-03-18','2026-01-02',2,16),
      (638506,'AIMAU','0001903464','2022-04-26','2022-04-26','2025-05-02',1,11),
      (638799,'AIMBU','0001903464','2022-06-16','2022-06-29','2025-05-02',1,10)]
def init(db):
    pins=inputs(db)
    def pin(p,h):
        check(sha(p)==h,'原件变化 '+str(p));pins[str(p)]=h
    for f,h,parts in [(B,'160f69b8b9d66e86101f3888172b2d84e10639d4347e3de36c353fd7376a78fe',[('精确用途','t'),('股类原点','pt'),('季度提示','h')]),
        (REVIEW,'3f1bf5019c9e5a84807b1338ca1f0f350e857cef150af2f6789724c6828c53cc',[]),
        (SLAC,'6460c1b9fe98b29c9f76f522d1b43d5666d743e2c2dbddeb5b2b67b600fc51b6',[('复验并集','q0'),('资格调整并集','adj')]),
        (WIN,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',[('用途影响','usg')]),
        (CHAIN,'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75',[])]:
        pin(f,h)
        for nm,v in parts:
            p=f.parent/(nm+'.parquet');pin(p,read(f)['files'][p.name])
            db.read_parquet(str(p)).create_view(v)
    for p in [CAL,STOCKS]:pin(p,PINS[p])
    paths=[]
    for p,h in read(STOCKS)['files'].items():
        if re.search('/year=202[1-6]/',p):
            pin(Path(p),h);paths.append(p)
    check(len(paths)==6,'行情分区')
    db.read_parquet(sorted(paths),hive_partitioning=False).create_view('prices')
    db.execute('create temp table units(id int,sym varchar,cik varchar,opening varchar,first_day varchar,end_day varchar,slot int,nq int)')
    db.executemany('insert into units values (?,?,?,?,?,?,?,?)',SPEC)
    return pins
def originals(pins):
    check(sha(RECEIPT)=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0' and sha(PACKAGE)==read(RECEIPT)['digest'],'目录')
    p25=RAW/'form25/0001354457-25-000683.xml'
    check(sha(p25)=='716f70815ca822f6713847d61f02728cfe628a22ec5c29273e66005a0ba41c17','25-NSE')
    xml=ET.parse(p25)
    check([xml.findtext(k) for k in ['exchange/cik','issuer/cik','descriptionClassSecurity']]==['0001354457','0001903464','Units, Subunits, Warrants'],'交易所')
    for p in [p25,RECEIPT,PACKAGE]:pins[str(p)]=sha(p)
    with ZipFile(PACKAGE) as z:
        groups={c:list(lookup(z,c)) for c in (1830033,1903464)}
    wanted=sorted(r for rs in groups.values() for r in rs if r[1] in ('10-K','8-A12B') or r[1]=='8-K' and r[0] in ('2021-03-22','2022-04-29','2022-06-15','2025-05-01','2025-05-05'))
    check(len(wanted)==15 and any(r[1]=='25-NSE' and r[0]=='2025-07-16' and '000135445725000683' in r[3] for r in groups[1903464]),'申报集合')
    proof=[]
    for d,k,_,r,stamp in wanted:
        f=ROOT/r;meta=f.with_suffix('.htm.json')
        check(read(meta)['url']=='https://www.sec.gov/Archives/edgar/data/'+r and read(meta)['sha256']==sha(f),'原件')
        for p in [f,meta]:pins[str(p)]=sha(p)
        b=f.read_text();parser=Text();parser.feed(b);parser.close()
        body=norm(' '.join(parser.parts));plain=norm(clean(b))
        pct=r.startswith('1830033/')
        evidence={
          '2021-03-17':['three quarters of one warrant','The Nasdaq Stock Market LLC'],
          '2021-03-22':['its Units began trading on the Nasdaq Capital Market under the symbol “PCTTU”','“PCTTW” on March 18, 2021','74623V 103, 74623V 202 and 74623V 111'],
          '2022-04-22':['one Class 1 redeemable warrant and one-half of one Class 2 redeemable warrant','New Units, consisting of one Class A ordinary share'],
          '2022-06-15':['commencing on June 16, 2022','“AIMBU” and “AIMAW”','continue to trade under the symbol “AIMAU”'],
          '2025-05-01':['suspended from trading on Nasdaq at the opening of business on May 5, 2025'],
          '2025-05-05':['“AIMUF,” “AIMTF,” and “AIMWF”','on May 5, 2025']}.get(d,[])
        if d in ('2023-04-17','2025-04-15'):
            evidence+=['commenced public trading on April 26, 2022','commenced separate public trading on June 16, 2022']
        check(all(e in body and e in plain for e in evidence),'日期原文 '+d)
        syms=[] if k=='8-A12B' or d=='2025-05-05' else ['PCTTU','PCT'] if pct else ['AIMAU'] if d=='2025-05-01' else ['AIMAU','AIMBU']
        shown={}
        for sym in syms:
            hit=table(f,sym)
            check(len(hit)==1 and hit[0]['raw_lines'] and 'nasdaq' in hit[0]['market'].lower(),'封面 '+d+sym)
            row=hit[0];label=row['title'].lower()
            check((sym=='PCT' and label.startswith('common stock')) or (sym!='PCT' and label.startswith(('units','new units')) and 'warrant' in label),'股类 '+d)
            shown[sym]=row
        proof.append(dict(filed=d,accepted=stamp,path=r,kind=k,positions=[body.index(e) for e in evidence],rows=shown))
    stock={r['ticker']:r['cusips'].split() for r in raw('tickers') if r['table']=='stocks' and r['ticker'] in {'PCT','PCTTU','AIMAU','AIMBU'}}
    check(stock['PCTTU'][1]=='74623V202' and stock['PCT'][0]=='74623V103' and len(stock['AIMAU'])==len(stock['AIMBU'])==1,'季度匹配')
    return proof
def assess(db):
    q=db.execute
    def facts(sql):return [list(x) for x in q(sql).fetchall()]
    with gzip.open(CAL,'rt') as f:ds={r['session_date']:r['close'] for r in csv.DictReader(f)}
    days=list(ds)
    check(days==sorted(set(days)),'日历')
    q("""create temp table dates as with a as (select unnest(?) d,unnest(?) closing)
      select *,lag(d) over(order by d) prev_day,lead(d) over(order by d) next_day from a""",[days,list(ds.values())])
    q("""create temp table quotes as select u.id,u.sym,d.d,u.opening,u.first_day,d.d<u.first_day before_quote,
         p.date is not null row_found,try_cast(p.volume as double)=0 zero_v,
         if(p.date is null,'REVIEW_NO_BAR','ROW_ONLY') reason,false eligible from units u join dates d on d.d between u.opening and u.end_day
          left join prices p on p.ticker=u.sym and p.date=d.d""")
    check(facts("select sym,count(*),countif(not row_found),countif(before_quote<>not row_found),count(distinct d) from quotes group by 1 order by 1")==[
        ['AIMAU',758,0,0,758],['AIMBU',722,8,0,722],['PCTTU',1205,0,0,1205]],'价格跨度')
    q("""create temp table matched as select h.*,u.slot as corresponding_slot,not h.review and h.hint='UNIT' and h.owners=1
         and not h.removed and h.slot=u.slot as aligned from h join units u on h.id=u.id and h.sym0=u.sym and h.company=u.cik""")
    check(facts("""select sym0,count(distinct quarter_end) filter(aligned) from matched group by 1 order by 1""")==[
        ['AIMAU',11],['AIMBU',10],['PCTTU',16]],'单位季度')
    check(facts("""select count(*),count(distinct (p.adsh,p.anchor)),countif(p.venue0='NASDAQ' and p.component0 and p.unit0)
       from pt p join units u on p.id=u.id and p.sym0=u.sym and p.company=u.cik and p.day0::varchar between u.first_day and u.end_day""")==[[177,177,177]],'三段申报')
    q("""create temp table overlay as select p.*,i.sym,m.cik,m.venue,m.categories,d.next_day next_session,
      'UNIT_WITH_WARRANT' actual_type,true old_in_scope,false corrected_in_scope,false eligible from panel p
      join units u on u.id=p.id and p.asof_day between u.first_day and u.end_day
      join intervals i on p.id=i.id and i.sym=u.sym and i.lo<=p.asof_day and p.asof_day<i.hi
      join master m on m.permaticker=p.id::varchar and m.cik=u.cik and m.ticker=u.sym and m.price_role='stocks'
      join dates d on p.asof_day=d.d join quotes v on v.id=p.id and v.d=d.d and v.row_found
      where m.venue='NASDAQ' and (p.cutoff_utc::timestamptz=d.closing::timestamptz+interval 1 second)
       and (p.monthly and p.d=p.asof_day and left(d.next_day,7)<>left(d.d,7) or not p.monthly and p.d=d.prev_day)""")
    check(facts("select id,count(*),count(distinct (d,monthly)),countif(monthly),count(known_from) from overlay group by 1 order by 1")==[
        [634191,1263,1263,58,0],[638506,795,795,37,0],[638799,749,749,35,0]],'观察范围')
    q("""create temp table combined as select * from adj union all by name select id,if(monthly,'month','day') as clock,
      d as observation,asof_day as decision,next_session,1 old_state,'ELIGIBLE_VENDOR_RECONSTRUCTION' old_reason,venue old_venue_hint,venue new_venue_hint,
      venue market_candidate,'UNIT_NOT_COMMON' issue,'EXCLUDE_UNIT_ONLY' restriction,
      null historical_vendor_known_at,false use_allowed from overlay""")
    q("""create temp table delta0 as with roles as (select id,d,asof_day,cutoff_utc,sym,if(monthly,'MOM12_1','ROC10') purpose,a_change input_mask from overlay
      union all select id,d,asof_day,cutoff_utc,sym,if(monthly,'GP_AT','NATR14'),b_change from overlay)
      select r.*,t.delta evidence_type,u.purpose is not null window_review from roles r left join t using(id,d,purpose,asof_day,cutoff_utc)
        left join usg u using(id,d,purpose,asof_day,cutoff_utc)""")
    q("""create temp table pending as select * from q0 union all by name select id,d,asof_day,purpose,input_mask,'UNIT_NOT_COMMON' venue_hold,sym stage0 from delta0""")
    q("""create temp table impact as select p.monthly,p.d,p.asof_day,count(*) before_n,countif(o.id is null) after_new_only,
      countif(o.id is not null) affected,countif(p.id=631099) ordinary_control,true recheck_label,true recheck_rank,false eligible
      from panel p join (select distinct monthly,d,asof_day from overlay) s using(monthly,d,asof_day)
      left join overlay o using(monthly,d,asof_day,id) group by 1,2,3""")
    check(facts("select count(*),count(distinct (id,clock,observation)),countif(use_allowed),countif(id=631099) from combined")==[[11049,11049,0,0]],'范围去重')
    check(facts("select count(*),count(distinct (id,d,purpose)) from pending")==[[146018,146018]],'用途去重')
    check(facts("select count(*),count(evidence_type),countif(evidence_type is not null and evidence_type not in ('WINDOW_ONLY','NEW_MARK')) from delta0")==[[5614,332,0]],'申报与实际观察')
    check(facts("select sum(affected),sum(before_n-after_new_only) from impact")==[[2807,2807]],'横截面')
    return dict(coverage=facts("select sym,count(*),countif(monthly),min(asof_day),max(asof_day) from overlay group by 1 order by 1"),
      quote=facts("select sym,count(*),countif(row_found),countif(zero_v),countif(before_quote) from quotes group by 1 order by 1"),
      classes=facts("select sym0,countif(aligned),countif(review) from matched group by 1 order by 1"),
      use=facts("select sym,count(*),count(evidence_type),countif(window_review),countif(evidence_type is null) from delta0 group by 1 order by 1"),
      universe=facts("select monthly,count(*),sum(affected),sum(ordinary_control) from impact group by 1 order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);proof=originals(pins);stats=assess(db)
        files=persist(db,Path(tmp),[('三段更正','overlay','id,d,monthly'),('季度对应','matched','id,period,slot'),
          ('日历报价','quotes','id,d'),('资格调整并集','combined','id,clock,observation'),('实际依赖','delta0','id,d,purpose'),
          ('复验并集','pending','id,d,purpose'),('受影响横截面','impact','monthly,d')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,proof=proof,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
