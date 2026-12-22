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

import csv,gzip
from collections import Counter
from datetime import timedelta
from sec_enlc_scope import REPORT as CLAIM,ROUTE,DIR,NAMES
from sec_notes_reverse import receipt
from research_qualification import REPORT as PRIOR,CAL
from xml.dom.minidom import parse
from sec_notes_link import result
from sec_notes_impact import receipt as impact
from sec_notes_partition import report
DEST=OUT/'更正独立核验'
REPORT=DEST/'双向资格与名单复验.json'
POLICY=dict(BASE,目标='独立复核ENLC的历史证券类别更正，合并待核入口。把同一证券存在多个场所、同一报表中其他证券的场所与真实历史冲突分开。',
 输入='已冻结研究资格候选、ENLC原始依据及更正层、旧日历、原复验任务、全部附注线索，包括非名单公司。',
 范围='十三个附注包的全部证券关联及未标记申报。ENLC复核仅限旧名单真实覆盖。原资格候选全部保留。',
 判断规则='交易所和公司分别核实，交易日历逐项反推实际键。一个证券在另一市场的记录不能否定Nasdaq登记。保留原始标题，仅对同申报、同主体代码和同标识下的标题作忽略大小写的精确比较。区分同表同证券、同表异证券、后续转板和未解释场所，保持证据等级。',
 输出='旧资格疑点与新更正逐键并集、四项输入复验路径、风险优先级和对账。人工抽核只看受影响范围及对照。',
 业务边界='更正只对原Nasdaq普通股名单的错入，非正式读取。停牌与摘牌、法定事件与报价末日不合并。没有向过去填入公司原件晚到的事实。',
 独立验收='依据独立日历重建日月键和用途，交易所XML及附件与发行人交叉，完整多重集核对可逆性。比较跨市场同代码与债券案例，未知不升档。')
def init(db):
    claim=read(CLAIM);prior=read(PRIOR)
    check(sha(CLAIM)=='58bdf43684033698f177543313adef9dc9fb8f462257c769adcaac1e7199181d'
        and sha(PRIOR)=='60aa890feb7d5ed16cfb419065e4c76370f8cb3c5f29aa2c5a7c8da0d1c01fdc'
        and sha(CAL)=='da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14','版本')
    pins={str(p):sha(p) for p in [CLAIM,PRIOR,CAL]}
    for p,h in claim['source'].items():
        check(sha(Path(p))==h,'依赖失效');pins[p]=h
    for name,r,f in [('gx',CLAIM,'更正层'),('qx',CLAIM,'实际依赖'),('total0',CLAIM,'复验并集'),
       ('init0',ROUTE,'旧键待核'),('inv',receipt(NAMES),'反向全表')]:
        path=r.parent/(f+'.parquet')
        check(sha(path)==read(r)['files'][path.name],'来源');pins[str(path)]=sha(path)
        db.read_parquet(str(path)).create_view(name)
    xml=parse(str(DIR/'primary_doc.xml'))
    check([n.firstChild.data for n in xml.getElementsByTagName('cik')]==['0000876661','0001592000'] and
      xml.getElementsByTagName('descriptionClassSecurity')[0].firstChild.data=='Common Units Representing Limited Liability Company Interests','证券类型')
    notice=(DIR/'ruleprovisionnotice.htm').read_text()
    check('0.1412' in notice and 'suspended from trading on January 31, 2025' in notice,'日期')
    for date,kind,stamp,rel,h,i,j in claim['proof']['issuer']:
        p=O/'01_原始数据源/SEC/原始申报文件'/rel
        t=clean(p.read_text());k=t.index('The New York Stock Exchange')
        check(sha(p)==h and 'Common Units Representing Limited Liability Company Interests' in
          ' '.join(t[k-100:k+70].replace('The New York Stock Exchange',' ').split()),'原表类别')
    return pins
def validate(db,tmp):
    q=db.execute
    with gzip.open(CAL,'rt') as f:days={r['session_date']:datetime.fromisoformat(r['close']) for r in csv.DictReader(f)}
    dates=list(days);nxt=dict(zip(dates,dates[1:]))
    end=set({d[:7]:d for d in dates}.values())
    old=read(PRIOR);extra=[];wanted=set()
    for d in dates:
        if d<'2015-01-01' or d>'2025-01-30':continue
        for monthly in (False,True):
            a=d if monthly else nxt[d]
            if a>='2025-01-31' or (monthly and d not in end):continue
            key=[187108,'month' if monthly else 'day',d,a,nxt[a],1,'ELIGIBLE_VENDOR_RECONSTRUCTION','NASDAQ','NASDAQ','NYSE',
             'WRONG_VENUE_AND_CLASS','EXCLUDE_FROM_XNAS_COMMON_KEEP_OLD',None,False]
            extra.append(key)
            for purpose in (['MOM12_1','GP_AT'] if monthly else ['ROC10','NATR14']):
                wanted.add((purpose,d,a,(days[a]+timedelta(seconds=1)).isoformat()))
    actual=set(q('select purpose,d,asof_day,cutoff_utc from qx').fetchall())
    check(actual==wanted and len(wanted)==5308 and len(extra)==2654,'日历')
    check(q("""select count(*),countif(old_in_scope and not corrected_in_scope and not eligible and known_from is null and
          corrected_type='LLC_COMMON_UNITS' and source_venue='NASDAQ' and documented_listing='NYSE') from gx""").fetchall()==[(2654,2654)],'更正方向')
    check(not q("""select 1 from gx full join (select distinct d,asof_day,purpose in ('GP_AT','MOM12_1') monthly from qx) b
       using(d,asof_day,monthly) where b.d is null or gx.d is null limit 1""").fetchall(),'日月归属')
    for a,b in [('init0','select * exclude(added) from total0 where not added'),
                ('select id,d,asof_day,purpose,input_mask,venue_hold from qx','select * exclude(added) from total0 where added')]:
        a='select * from init0' if a=='init0' else a
        for left,right in [(a,b),(b,a)]:
            check(not q(left+' except all '+right+' limit 1').fetchall(),'回退差集')
    arr=old['rows']+extra
    check(len({tuple(r[:4]) for r in arr})==len(arr) and not any(r[-1] for r in arr),'冲突')
    p=tmp/'keys.csv'
    with p.open('x') as f:
        w=csv.writer(f);w.writerow(old['columns']);w.writerows(arr)
    q("""create temp table changes as select id::integer id,* exclude(id,old_state,use_allowed),
       old_state::integer old_state,use_allowed::boolean use_allowed from read_csv(?,header=true,all_varchar=true)""",[str(p)])
    p.unlink()
    check(q('select count(*),countif(use_allowed) from changes').fetchall()==[(len(arr),0)],'并集')
    return Counter(r[10] for r in arr)
def triage(db):
    q=db.execute
    q("""create temp table tiers as with hints as (
      select adsh,id,sym0,lower(title0) key_title,bool_or(venue0='NASDAQ') same_title from inv where id_state='MATCH' group by all),
      classes as (select adsh,id,sym0,bool_or(venue0='NASDAQ' and kind0='COMMON_HINT') has_common
        from inv where id_state='MATCH' group by all)
      select v.adsh,v.anchor,v.id,v.day0,v.ddate,v.sym0,v.venue0,v.title0,v.kind0,v.finding,
         v.in_day,v.in_month,v.market_a,v.market_b,v.final0,v.reason0,v.refs,
         case when v.id=187108 and v.id_state='MATCH' then 'ENLC_OVERLAY'
          when v.id=193197 and v.id_state='MATCH' then 'GM_PRIOR'
          when v.id_state<>'MATCH' then 'UNRESOLVED_ID_OR_TAG'
          when v.finding='MARKET_REVIEW' and v.venue0<>'NASDAQ' and same_title then 'MULTIPLE_MARKET_TAGS'
          when v.finding='MARKET_REVIEW' and v.venue0<>'NASDAQ' and has_common and
             regexp_matches(lower(v.title0),'notes due [0-9]{4}') then 'SEPARATE_DEBT_TAG'
          when v.finding='CHAIN_REVIEW' and v.venue0='NASDAQ' and v.market_a='NASDAQ' and v.market_b='NASDAQ'
           and v.final0='NASDAQ' and v.kind0='COMMON_HINT' and v.in_day and exists(
             select 1 from move0 b where b.ticker=v.ticker and b.d>v.day0 and b.src='NASDAQ' and b.dst='OTC'
                and not exists(select 1 from move0 m where m.ticker=b.ticker and m.d>b.d))
            then 'LATER_OTC_CHECK_SEPARATELY'
          else v.finding end review_route,false eligible from inv v
           left join classes using(adsh,id,sym0) left join hints h on h.adsh=v.adsh and h.id=v.id and h.sym0=v.sym0 and lower(v.title0)=h.key_title""")
    check(q('select count(*),countif(eligible),count(distinct adsh) from tiers').fetchall()==[(268330,0,193503)],'样本守恒')
    check(q("""select countif(review_route='ENLC_OVERLAY'),countif(review_route='GM_PRIOR'),
       countif(review_route='SEPARATE_DEBT_TAG' and sym0='MSFT'),countif(review_route='MULTIPLE_MARKET_TAGS' and sym0='DJT')
       from tiers""").fetchall()==[(31,33,6,21)],'边界样本')
    return [list(r) for r in q("""select review_route,count(*),countif(in_day),countif(in_month),count(distinct id) from tiers group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);issues=validate(db,Path(tmp))
        files=[p for p in pins if '/02_标准化数据/actions/' in p and p.endswith('.parquet')]
        if not files:
            r=receipt(NAMES)
            files=[p for p,h in read(r)['source'].items() if '/02_标准化数据/actions/' in p and p.endswith('.parquet')]
            for p in files:
                check(sha(Path(p))==read(r)['source'][p],'原行动');pins[p]=sha(Path(p))
        db.execute("""create temp table move0 as select ticker,date::date d,
          max(contraname) filter(action='exchangefrom') src,max(contraname) filter(action='exchangeto') dst
          from read_parquet(?,hive_partitioning=false) where action like 'exchange%' group by 1,2
          having countif(action='exchangefrom')=1 and countif(action='exchangeto')=1""",[files])
        stats=dict(issues=dict(issues),risk=triage(db))
        files=persist(db,Path(tmp),[('资格调整并集','changes','id,clock,observation,decision'),('追查分类','tiers','adsh,anchor,id')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'附注更正复验.lock'):run()
