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
from sec_label_union import REPORT as UNION,END,LBL,EDGE,LOOK,PRICE,EARLIER,LABEL,FIX,inputs,sources
from sec_unit_batch import NAMES,receipt,WIN,CHAIN
from research_unit_chain import RAW as QUARTERS
from sec_class_ledger import raw
FROM=receipt(NAMES)
DEST=OUT/'全池产品性质'
REPORT=DEST/'存托证券与合伙单位复查.json'
POLICY=dict(BASE,目标='修正仅按供应商普通股分类及单位后缀筛查时遗漏的存托凭证、合伙及权益单位。区分认购权和基础股份。',
 范围='全池逐日和月末全部冻结观察、历史代码、三十包申报位置和二十四期申报证券清单。追溯旧风险独有观察和旧未提示范围。',
 输入='申报交易代码、证券标题及场所原键，季度清单和主档原行，旧资格与收益观察独立复验清单。',
 判断规则='按交易日、原证券编号、历史代码和申报主体保留正反证据。申报同码多种权利、主体变化、无代码、一对多匹配不直接做排除。',
 业务边界='仅追踪股类，季度证据按申报证券编号唯一性区分。非普通股线索不得外推至整段。旧标签风险只在事后对账，不能影响进入定位。',
 输出='产品线索及对照、季度匹配原行、逐证券区间、历史观察反查、旧风险单侧交集。缺证保持原状态。',
 独立验收='原始主档和定宽清单直接对码，抽取原始证券标题复读正反样本，检查同码权利、空格合并、历史换类、存托与普通股并列。')
def init(db):
    pins=inputs(db)
    sources(db,pins,[(UNION,'51081f852666c597d6e4354f897abee6b05053a19f336a21dd3260d8cc35c5fd',[('股类标签复验','u')]),
        (END,'e273b082a43e4039310febf5bb85eae0c8772bdd0d4550f18f32d4b94f16c06f',[('复验并集','priorq')]),
        (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('资格调整并集','adj')]),
        (FROM,'808dc1819b3131fa22aef6718f8a4034e0ca158957e68b7f650ab7cfbc617910',[('反向全表','inv')]),
        (WIN,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',[('证据区间','seg')]),
        (CHAIN,'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75',[('季度类别定位','qt')])])
    q=db.execute
    q("""create temp table clock0 as select p.*,i.sym,i.lo,i.hi,m.cik,m.ticker,m.categories
      from panel p left join intervals i on i.id=p.id and p.asof_day>=i.lo and p.asof_day<i.hi
      left join master m on m.permaticker=p.id and m.price_role='stocks'""")
    check(q("select count(*),count(distinct(id,d,monthly)) from clock0").fetchall()==[(7612689,7612689)],'原轴')
    from collections import Counter
    master={};owners=Counter()
    for j,r in enumerate(raw('tickers'),2):
        if r['table']=='stocks':
            codes=r['cusips'].split();master[j]=(int(r['permaticker']),codes);owners.update(codes)
    q('create temp table sections(period varchar,line_no int,title varchar,kind varchar)')
    for key in sorted(read(CHAIN)['periods']):
        p=QUARTERS/(key+'.txt')
        pins[str(p)]=sha(p);check(pins[str(p)]==read(CHAIN)['source'][str(p)],'季度原件')
        data=p.read_bytes().splitlines();block=[]
        for i,j,s,n,c,l,removed in q("""select id,source_line,slot,codes,owners,line_no,removed from qt
          where period=? and line_no is not null and id in (select id from clock0)""",[key]).fetchall():
            line=data[l-1]
            num,codes=master[j];code=line[:9].decode()
            check(len(line)==80 and num==i and len(codes)==n and codes[s-1]==code and owners[code]==c and
               (b'*D*' in line[67:])==removed,'原编号')
            t=line[40:67].decode().strip().upper()
            kind='ADS' if re.search(r'\b(?:ADS|ADR|DEPOSIT[AO]RY|SPONSORED)\b',t) else 'UNIT' if re.search(r'\b(?:UNIT|UNITS|UTS?|LTD PARTNER|LP INT)\b',t) else 'OTHER'
            block.append((l,t,kind))
        lines=sorted(set(block))
        q('insert into sections select ?,unnest(?),unnest(?),unnest(?)',[key,*map(list,zip(*lines))])
    q("""create temp table refs as select a.*,b.title,b.kind from qt a join sections b using(period,line_no)
      where a.id in (select id from clock0)""")
    check(q("""select count(*)=(select count(*) from qt where id in (select id from clock0) and line_no is not null),
        count(distinct period) from refs""").fetchall()==[(True,24)],'季度可比位置')
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    q("""create macro product0(x) as case
        when regexp_matches(x,'^american(depositary|depository)(share|receipt)|^ads(s|each|$)') then 'ADS'
        when regexp_matches(x,'^commonunits?.*limitedpartner|^units?.*limitedpartner') then 'PARTNER'
        when starts_with(x,'tangibleequityunit') then 'EQUITY_UNIT'
        when starts_with(x,'commonunit') then 'UNIT'
        when regexp_matches(x,'deposit[oa]ry|limitedpartner|limitedliability') then 'REVIEW'
        when regexp_matches(x,'(right|warrant|preferred)') then 'RIGHTS_OTHER'
        when regexp_matches(x,'^(class[a-z])?(commonstock|ordinaryshare|commonshare)') then 'BASE_SHARE'
        else 'OTHER' end""")
    q("""create macro canon0(x) as lower(regexp_replace(x,'[^a-zA-Z]','','g'))""")
    cases=[('AmericanDepositaryShares,each','ADS'),('6.00% Tangible Equity Units','EQUITY_UNIT'),
      ('Common units representing limited partner interests','PARTNER'),('Common Stock with purchase rights','RIGHTS_OTHER'),
      ('Class A common stock','BASE_SHARE'),('Ordinary shares represented by American Depositary Shares','REVIEW'),
      ('Common Units','UNIT'),('Class A Shares, Representing Limited Partner Interests','REVIEW'),('Depositary Shares','REVIEW')]
    check(all(q('select product0(canon0(?))',[v]).fetchall()==[(expected,)] for v,expected in cases),'边界试例')
    q("""create temp table filings as select id,sym0 sym,lo,hi,company,cik,adsh,day0::varchar dt,filed,form,title0,venue0,anchor,context,
       id_state,inconsistent,in_day,in_month,product0(canon0(title0)) kind,false eligible from inv
       where in_day or in_month""")
    q("""create temp table candidates as with seed as (
       select distinct id,sym,lo,hi from filings where kind in ('ADS','PARTNER','EQUITY_UNIT','UNIT','REVIEW')
       union select distinct c.id,c.sym,c.lo,c.hi from (select distinct id,sym,lo,hi from clock0) c join refs b
            on b.id=c.id and b.quarter_end>=c.lo and b.quarter_end<c.hi where b.kind='ADS' and b.status='SINGLE_HINT')
       select s.*,min(t.dt) filter(t.kind in ('ADS','PARTNER','EQUITY_UNIT','UNIT') and t.id_state='MATCH') first_hit,
       max(t.dt) filter(t.kind in ('ADS','PARTNER','EQUITY_UNIT','UNIT') and t.id_state='MATCH') last_hit,
       count(distinct t.adsh) filter(t.kind='ADS' and t.id_state='MATCH') ads_n,
       count(distinct t.adsh) filter(t.kind in ('PARTNER','EQUITY_UNIT','UNIT') and t.id_state='MATCH') unit_n,
       count(distinct t.adsh) filter(t.kind='BASE_SHARE' and t.id_state='MATCH') base_n,
       countif(t.id_state<>'MATCH') mismatch_n,countif(t.inconsistent) inconsistency_n,
       countif(t.kind='REVIEW') look_n,false eligible from seed s left join filings t using(id,sym,lo,hi) group by all""")
    q("""create temp table elected as with quarter as (
       select s.id,s.sym,s.lo,s.hi,count(distinct r.period) filter(r.kind='ADS' and r.status='SINGLE_HINT') q_ads,
       count(distinct r.period) filter(r.kind='UNIT' and r.status='SINGLE_HINT') q_unit,
       count(distinct r.period) filter(r.kind in ('UNIT','ADS') and r.status<>'SINGLE_HINT') q_unclear
       from candidates s left join refs r on r.id=s.id and r.quarter_end>=s.lo and r.quarter_end<s.hi group by all)
       select s.*,q.q_ads,q.q_unit,q.q_unclear,case
         when s.mismatch_n>0 or s.inconsistency_n>0 then 'IDENTITY'
         when s.base_n>0 or s.unit_n>0 and s.ads_n>0 then 'MULTI_CLASS'
         when s.ads_n>0 and q.q_ads>0 then 'ADS_BOTH'
         when s.unit_n>0 and q.q_unit>0 then 'UNIT_BOTH'
         when s.unit_n+s.ads_n>0 then 'TITLE_ONLY'
         else 'REVIEW_ONLY' end route0 from candidates s join quarter q using(id,sym,lo,hi)""")
    q("""create temp table points as select f.id,f.sym,f.lo,f.hi,f.dt,count(distinct adsh) sources_n,
       countif(kind in ('ADS','PARTNER','EQUITY_UNIT','UNIT') and id_state='MATCH' and venue0='NASDAQ') title_n,
       countif(kind='BASE_SHARE') share_n,countif(id_state<>'MATCH') different_n,
       countif(kind in ('REVIEW','RIGHTS_OTHER')) uncertain_n
       from filings f join elected s using(id,sym,lo,hi) group by all""")
    q("""create temp table flagged as select c.id,c.d,c.monthly,c.asof_day,c.cutoff_utc,c.sym,c.lo,c.hi,c.cik,c.ticker,
       c.a_state,c.b_state,c.a_change,c.b_change,s.route0,p.title_n,p.share_n,p.different_n,p.uncertain_n,
       c.asof_day between s.first_hit and s.last_hit inside0,
       a.id is not null in_adj,false eligible from clock0 c join elected s using(id,sym,lo,hi)
       left join points p on (p.id,p.sym,p.lo,p.hi,p.dt)=(c.id,c.sym,c.lo,c.hi,c.asof_day)
       left join adj a on a.id=c.id and a.observation=c.d and a.clock=if(c.monthly,'month','day')""")
    check(facts("select count(*)=count(distinct(id,d,monthly)),countif(eligible) from flagged")==[[True,0]],'观察范围')
    q("""create temp table compare0 as select u.id,u.d,u.monthly,u.asof_day,c.sym,c.lo,c.hi,u.origin,f.route0,s.status,s.product_hint,
       s.side0,s.event_id,case when f.id is not null then 'PRODUCT' when s.id is not null then 'SEPARATION' else 'OTHER' end reason,false eligible
       from u join clock0 c using(id,d,monthly,asof_day) left join flagged f using(id,d,monthly,asof_day)
       left join seg s on (s.id,s.sym,s.lo,s.hi)=(c.id,c.sym,c.lo,c.hi) where u.origin='PRESERVED'""")
    check(facts('select count(*),count(distinct (id,d,monthly)) from compare0')==[[10362,10362]],'单侧保留')
    q("""create temp table titles as select f.* from filings f join elected s using(id,sym,lo,hi)""")
    return dict(scope=facts("select count(*),count(distinct id),countif(monthly),countif(in_adj),countif(title_n>0) from flagged"),
      routes=facts("select route0,count(*),count(distinct id),countif(title_n>0) from flagged group by 1 order by 1"),
      prior=facts("select reason,count(*),count(distinct id) from compare0 group by 1 order by 1"),
      all_titles=facts("select kind,count(*) from filings group by 1 order by 1"),
      tests=len(cases),quarter=facts("select count(*),count(distinct id),countif(kind='ADS'),countif(kind='UNIT') from refs"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('申报标题','titles','id,lo,dt,adsh,anchor'),('季度类别','refs','id,slot,period'),('证据区间','elected','id,lo,sym'),('观察复查','flagged','id,d,monthly'),('旧侧独有','compare0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
