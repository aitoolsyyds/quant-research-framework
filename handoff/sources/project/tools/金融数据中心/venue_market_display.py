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
def token(s):
    return re.sub(r'\s+','',norm(s)).casefold()
def symbol(s):
    return s[1:-1].strip() if (s[:1],s[-1:]) in [('“','”'),('"','"'),('‘','’')] else s
def exchange(s):
    t=token(s)
    if 'nasdaq' in t and 'newyork' not in t and 'boston' not in t and 'nasdaqbx' not in t:return 'NASDAQ'
    if 'newyorkstockexchange' in t or 'nyse' in t:return 'NYSE_FAMILY'
    if 'chicagostockexchange' in t:return 'CHX'
    return 'OTHER'
def entries(raw):
    doc=Cover();doc.feed(raw);doc.close()
    check(doc.hide==0,'可见部分')
    matches=[]
    for no,cells in doc.out:
        if no>100:continue
        for j,s in enumerate(cells):
            if not j or j+1==len(cells):continue
            title=' '.join(cells[:j]);text=' '.join(cells[j+1:])
            if exchange(text)=='OTHER':continue
            if not re.fullmatch('[A-Z0-9.-]{1,14}',symbol(s)):continue
            matches.append((no,title,symbol(s),text,exchange(text)))
    return matches
def hidden_fields(raw):
    out=[]
    for m in re.finditer(r'(?is)<ix:hidden\b[^>]*>(.*?)</ix:hidden\s*>',raw):
        for fact in re.finditer(r'(?is)<ix:nonnumeric\b([^>]*)>(.*?)</ix:nonnumeric\s*>',m[1]):
            at={k.lower():v for k,_,v in re.findall(r"""(?s)([\w:-]+)\s*=\s*(["'])(.*?)\2""",fact[1])}
            if at.get('name','').lower()!='dei:securityexchangename':continue
            out.append((at.get('contextref'),clean(fact[2]),at.get('id'),m.start(1)+fact.start()))
    return out
DEST=OUT/'登记展示与结构字段'
REPORT=DEST/'证券正文市场证据.json'
POLICY=dict(BASE,目标='把多市场登记、债券、主件显示冲突与真正待核的市场差异分开，避免整家公司误排。',
 范围='非 Nasdaq 市场登记且在旧池的全部有效匹配。既有三类已调整记录原样保留，复查其余及与交易所变更同时命中者。',
 输入='历史身份反查、逐件定位、原始申报页面与校验、SEC隐藏字段、支持本次定位的相关代码与同文对照。',
 判断规则='按申报号、同一代码和同股类逐行读取。相同证券多市场不代表唯一交易所；同码债务不得代替普通股。正文与登记字段不同按冲突隔离。',
 容差='去空白、大小写、成对引号；证券代码含标点精确保留。登记标题只给股类未给票面值时另标明，不能按简称推断同股。',
 输出='逐件正文行、隐藏字段、判定及原始冲突分组。保留其余股类对照。',
 业务边界='不按来源投票。封面、附注和标记同源。申报未列出完整行不推断当前市场。暂未改变任何正式资格和原始数据。',
 核验依据='展示行号、原始标题、代码、市场文本、同一上下文内隐藏字段、原始位置和提交日。',
 独立验收='用第二种解析直接从主文件取完整行比对顺序，再比对多市场、同一代码债务、隐藏字段、双股类及前一批证据。')
def init(db):
    pins={}
    sources(db,pins,[(SRC,SRC_HASH,[('争议','cases'),('原件','docs')]),(REV,RH,[('反向全表','inv')])])
    params=read(SRC)['source']
    db.execute('create temp table covers(rel varchar,line0 int,title varchar,sym varchar,market varchar,venue varchar)')
    db.execute('create temp table hidden0(rel varchar,context0 varchar,market varchar,tag varchar,offset0 int)')
    visible=[];hidden=[]
    for rel,dig,meta in db.execute("select rel,hash0,meta from docs where status0='PRESENT' order by rel").fetchall():
        p=ROOT/rel;m=p.with_suffix(p.suffix+'.json')
        check(sha(p)==params[str(p)]==dig and sha(m)==params[str(m)]==meta,'主件')
        pins[str(p)]=dig;pins[str(m)]=meta
        raw=p.read_text()
        visible.extend((rel,*v) for v in entries(raw))
        hidden.extend((rel,*v) for v in hidden_fields(raw))
    if visible:db.executemany('insert into covers values (?,?,?,?,?,?)',visible)
    if hidden:db.executemany('insert into hidden0 values (?,?,?,?,?)',hidden)
    return pins
def assess(db):
    q=db.execute
    def facts(s):return [list(x) for x in q(s).fetchall()]
    q("""create temp table checks as with presentations as (
       select c.adsh,c.anchor,v.line0,v.sym,v.title,v.venue,v.market,
          lower(regexp_replace(c.title0,'[[:space:]]+','','g')) tag_title,
          lower(regexp_replace(v.title,'[[:space:]]+','','g')) shown_title
          from cases c join covers v on v.rel=c.rel and c.sym0=v.sym where not prior_only)
        select *,tag_title=shown_title same_title,starts_with(shown_title,tag_title||',$') limited_title,
          regexp_matches(shown_title,'^(class[a-z])?commonstock') and venue='NASDAQ' common0
        from presentations""")
    q("""create temp table choice as with head as (
        select adsh,anchor,count(*) n,countif(same_title) matched,countif(limited_title) brief,
         countif(same_title and venue='NASDAQ') q_rows,countif(same_title and venue<>'NASDAQ') other_rows,
         countif(common0) commons from checks group by 1,2),
       tags as (select c.adsh,c.anchor,count(*) hidden_n,
          countif(h.market=c.venue0) hidden_exact from cases c join hidden0 h on c.rel=h.rel and c.context=h.context0 group by 1,2),
       structured as (select i.adsh,i.id,i.sym0,countif(i.venue0='NASDAQ' and i.kind0='COMMON_HINT') positive_rows
          from inv i where id_state='MATCH' group by 1,2,3)
       select c.*,d.status0,n,matched,brief,q_rows,other_rows,commons,hidden_n,hidden_exact,positive_rows,
          case when c.prior_only then 'EXISTING_ADJUSTMENT'
               when d.status0 is distinct from 'PRESENT' then 'NO_DOCUMENT'
               when n is null then 'NO_VISIBLE_ROW'
               when route0='DEBT' and commons>0 and positive_rows>0 and regexp_matches(lower(title0),'notes due [0-9]{4}')
                    and other_rows>0 then 'DISTINCT_DEBT'
               when matched=0 and brief>0 then 'TITLE_SHORT'
               when matched=0 then 'TITLE_UNRESOLVED'
               when q_rows>0 and other_rows>0 then 'MULTI_MARKET'
               when q_rows>0 and hidden_exact>0 then 'HIDDEN_MISMATCH'
               when q_rows>0 then 'DISPLAY_MISMATCH'
               else 'OTHER_VISIBLE' end class0
       from cases c left join docs d using(rel) left join head using(adsh,anchor)
       left join tags using(adsh,anchor) left join structured using(adsh,id,sym0)""")
    check(facts("select count(*),count(distinct(adsh,anchor)),countif(eligible) from choice")==[[305,305,0]],'主键')
    return dict(grouped=facts("""select class0,count(*),count(distinct adsh),count(distinct id),countif(route0='CHAIN_OVERLAP'),
       countif(in_month) from choice group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("正文","covers","rel,line0,sym,title"),("隐藏字段","hidden0","rel,offset0"),("同码对照","checks","adsh,anchor,line0,title"),("判定","choice","adsh,anchor")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
