"""Corroborate event dates and ratios separately from price, identity and timing eligibility."""
from datetime import datetime,date
from decimal import Decimal
from collections import defaultdict
import re
from center import O
from study_v31 import study, M, PINS, sha, pin, read, check
from diagnostic_v31 import source
from symbol_effective_check import Alert, check_digit
from review_amounts import clean

SEC=M/'V3.1研究输入/0a11f97788880143/拆股事件与SEC原件定位.json'
SEATS=M/'V3.1研究输入/b6b381a2e7af2632/前20变化与公司行动.json'
MULT=M/'V3.1研究输入/9c2b20e238837429/换榜拆股窗口原件复核.json'
PINS.update({SEC:'ab96a0689e065cd7f2b0dbf3fb261ff7285318042688e60a30172f506ab6e49f',
    SEATS:'6e0bec5584933c2a095cf69792a93ab82275788082bbea4d4c26ab382a43b5d8',
    MULT:'76e6e0c8da16063e552b67a26087723d8006481cc76d55f91160759f7c686cc2'})
CODES={'2024-389':'NDRA','2025-275':'EKSO','2024-340':'LUCY','2024-42':'TCRT',
       '2024-177':'ALLR','2024-420':'ALLR','2025-47':'TNXP','2023-323':'VTGN',
       '2023-192':'ENSC','2024-595':'ENSC','2023-262':'TNXP','2018-211':'TNXP'}
PAT=re.compile(r'(?<![\d.,/])(\d+(?:\.\d+)?)\s*(?:-?\s*for\s*-?|:)\s*(\d+(?:\.\d+)?)(?![\d/])',re.I)


def notice(code):
    p=O/'01_原始数据源/交易所官方数据'/('ECA'+code+'.html')
    meta=p.with_suffix('.json')
    pin(meta,sha(meta))
    info=read(meta)
    pin(p,info['sha256'])
    url='https://www.nasdaqtrader.com/TraderNews.aspx?id=ECA'+code
    check(info['url']==url and info['path']==str(p),'alert binding')
    raw=p.read_text(encoding='utf-8-sig')
    parser=Alert()
    parser.feed(raw)
    return url,' '.join(parser.words),clean(raw),info['at']


def alerts():
    _,txt,_,_=notice('2026-301')
    check('Current CUSIP: 282644400' in txt and 'Current Symbol: EKSO New Symbol: CHRN Marketplace Effective Date: May 5, 2026' in txt,'change')
    rows=[]
    for code,sym in CODES.items():
        url,msg,alt,seen=notice(code)
        matches=re.findall(r'\(([A-Z]+)\) will effect a [^()]{1,70}\(1-([\d.]+)\) reverse split of its [^.]{1,60}\. The reverse stock split will become effective on (?:\w+day, )?(\w+ \d+, \d{4})\.',msg,re.I)
        check(len(matches)==1 and matches[0][0]==sym,code)
        _,n,day=matches[0]
        dt=datetime.strptime(day,'%B %d, %Y').date()
        cusip=re.search(r'CUSIP number will change to ([A-Z0-9]{9})',msg,re.I)[1]
        check(check_digit(cusip) and all(t in alt for t in [day,sym,cusip,'1-'+n]),'crosscheck '+code)
        if sym=='EKSO':
            check(cusip=='282644400','issue')
        rows.append((sym,dt,n,cusip,url,seen))
    return rows


def ratios(text,dt):
    s=text.replace('–','-').replace('‑','-').replace('−','-').lower()
    date_term=re.compile(r'\b'+dt.strftime('%B').lower()+r'\s+0?'+str(dt.day)+r',?\s+'+str(dt.year)+r'\b')
    results=set()
    for m in PAT.finditer(s):
        left,right=map(Decimal,m.groups())
        if left<=0 or right<=0 or left==right:
            continue
        matches=[r for r in re.finditer(r'\b(?:stock split|reverse split|share consolidation)\b',s)
                 if abs(r.start()-m.start())<=100]
        if any(abs(d.start()-m.start())<=160 and abs(d.start()-r.start())<=160 for d in date_term.finditer(s) for r in matches):
            results.add((str(left),str(right)))
    return results


def prepare(db):
    q=db.execute
    test=date(2025,6,2)
    check(ratios('June 2, 2025 1-for-15 reverse stock split',test)=={('1','15')} and
          not ratios('June 1, 2025 1-for-15 reverse stock split',test) and
          not ratios('June 2, 2025 share price 1:2',test),'text regression')
    for p,n,t in [(SEC,'拆股证券沿革与披露索引','events'),(SEC,'披露对应','trace'),(SEC,'原件定位','notes'),
        (SEC,'数值线索','facts'),(MULT,'拆股与两源调整比例','basis'),(SEATS,'同代码窗口内公司行动','links')]:
        source(db,p,n,t)
    q('create temp table notices(symbol varchar,dt date,denom varchar,cusip varchar,url varchar,collected varchar,primary key(symbol,dt))')
    db.executemany('insert into notices values (?,?,?,?,?,?)',alerts())
    hits=[]
    for sid,dt,period,acc,i,j,text in q("""select id,dt,period,acc,ordinal,offset0,snippet from trace join notes using(period,acc)
        where match_symbol and filed>=dt""").fetchall():
        for left,right in sorted(ratios(text,dt)):
            hits.append((sid,dt,period,acc,i,j,left,right))
    q('create temp table phrases(id varchar,dt date,period varchar,acc varchar,ordinal int,offset0 int,lhs varchar,rhs varchar)')
    db.executemany('insert into phrases values (?,?,?,?,?,?,?,?)',hits)
    q("""create temp table evidence as with p as (
       select a.id,a.dt,countif(abs(lhs::double/rhs::double/a.factor::double-1)<=0.001) mentions,
       countif(abs(lhs::double/rhs::double/a.factor::double-1)>0.001) other_ratio
       from events a join phrases using(id,dt) group by all),
       f as (select a.id,a.dt,countif(abs(f.factor::double/a.factor::double-1)<=0.001) nums,
        countif(abs(f.factor::double/a.factor::double-1)>0.001) other_num
        from events a join facts f on f.cik=a.cik and f.dt=a.dt and f.unit='pure' and f.filed>=a.dt group by all)
       select a.*,n.url,n.cusip,n.denom,
          coalesce(abs(n.denom::double*a.factor::double-1)<=0.001,false) exchange_match,
          coalesce(p.mentions,0) exact_note,coalesce(p.other_ratio,0) note_other,
          coalesce(f.nums,0) exact_num,coalesce(f.other_num,0) num_other
       from events a left join p using(id,dt) left join f using(id,dt)
       left join notices n on a.candidate=n.symbol and a.dt=n.dt""")
    q("""create temp table impact as select b.*,e.dt,e.candidate,e.exchange_match,e.exact_note,e.exact_num,e.url,
       abs(b.primary_factor*e.denom::double-1)<=0.01 primary_consistent,
       abs(b.other_factor*e.denom::double-1)<=0.01 reference_consistent
       from basis b join links l using(id,variant,t1,ticker) join evidence e on e.id=b.id and e.dt=l.dt
       where l.action='split' and b.events=1 and e.components=1""")
    counts=q("""select count(*),countif(exchange_match),countif(exact_note>0),countif(exact_num>0),
        countif(exact_note>0 or exact_num>0 or exchange_match),countif(note_other>0 or num_other>0),
        countif(exchange_match and (exact_note>0 or exact_num>0)),countif(released) from evidence""").fetchone()
    check(counts[0]==337 and counts[1]==len(CODES) and counts[-1]==0,'notices')
    check(q('select count(*),count(distinct(variant,id,t1)) from impact').fetchone()==(2840,2840),'count')
    rows=q("""select variant,direction,count(*),countif(primary_consistent),countif(reference_consistent),
        countif(other_constant),countif(same_file) from impact where exchange_match group by all order by 1,2""").fetchall()
    return dict(columns=['events','exchange','text_clue','numeric_clue','any','other_ratio_present','exchange_plus_sec','released'],
        counts=list(counts),seat_columns=['variant','direction','n','primary','reference','flat','same_bytes'],
        cases=[list(r) for r in rows]),[('交易所原公告','notices','symbol,dt'),('申报文字候选','phrases','id,dt,period,acc,ordinal,offset0,lhs,rhs'),
            ('独立事件证据','evidence','id,dt'),('单次事件席位与倍率','impact','variant,id,t1')]


if __name__=='__main__':
    study(__file__,'交易所事件与SEC日期比例比对','只事后查证。纳斯达克公告按历史代码、生效日、比例及CUSIP校验。SEC文字按同申报代码、同日、近邻数值找线索。结构化按同CIK日期查。事件倍率相对误差0.1%、行情倍率1%只作筛查。不同口径不能投票更正，同日多事件另列，未签发资格。',prepare,'03')
