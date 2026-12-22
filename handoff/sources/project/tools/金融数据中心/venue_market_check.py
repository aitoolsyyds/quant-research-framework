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
from venue_market_display import REPORT as SHOW
SHOW_HASH='8934b835fb4ea25f34b3f81a3a7fef3af854c3a1af3f76942192a0b87ad3408a'
def norm2(t):return ''.join(t.replace('\u200b','').replace('\ufeff','').lower().split())
def celltext(s):return norm2(html.unescape(re.sub(r'(?is)<[^>]+>',' ',s)))
def rawrows(s):
    plain=re.sub(r'(?is)<(script|style|ix:header|ix:hidden)\b[^>]*>.*?</\1\s*>','',s)
    for j,m in enumerate(re.finditer(r'(?is)<tr\b[^>]*>(.*?)</tr\s*>',plain),1):
        if j>100:break
        cc=[celltext(k) for k in re.findall(r'(?is)<t[dh]\b[^>]*>(.*?)</t[dh]\s*>',m[1])]
        cc=list(filter(bool,cc))
        if cc:yield j,cc

from html.parser import HTMLParser
class Tags(HTMLParser):
    def __init__(self):
        super().__init__();self.depth=0;self.item=None;self.fields=[]
    def handle_starttag(self,name,attrs):
        if name=='ix:hidden':self.depth+=1
        a=dict(attrs)
        if self.depth and name=='ix:nonnumeric' and a.get('name','').casefold()=='dei:securityexchangename':
            self.item=(a['contextref'],a.get('id'));self.value=[]
    def handle_data(self,s):
        if self.item:self.value.append(s)
    def handle_endtag(self,name):
        if name=='ix:nonnumeric' and self.item:
            self.fields.append((*self.item,''.join(self.value).strip()));self.item=None
        if name=='ix:hidden':self.depth-=1
DEST=OUT/'市场差异复验'
REPORT=DEST/'原件复核与定位.json'
POLICY=dict(BASE,目标='从原始行反向验证登记差异，回查可能关联的观察键，防止同码债券或多市场触发错误剔除。',
 范围='全部匹配且处在旧池的非空非 Nasdaq 登记，保留前次调整的单独口径。原件独立解析限其余98份。',
 输入='申报和相邻受理时钟、档案定位、既有封面样本及逐件回执。',
 判断规则='先从申报与观察日期重建分母，再用行分割及隐藏标签事件比对封面。保留权证等对照，并按受理序号追溯每个观察点。',
 容差='空白与成对引号格式归一，证券代码内部空白单列，禁止把权证拼成基础股票。',
 输出='完整判定、其他证券对照、日月关联、旧样本与独立判读。',
 业务边界='仅供事后核验。已有调整不复述为重新取证。同件标记和显示不是两个独立来源，观察关联不证明可用时点、实际影响或持续上市。',
 核验依据='原件长度、下载回执、完整URL、双向行计数、隐藏上下文、永久身份、时钟和同一观察点去重。',
 独立验收='按另一实现重算103个锚点和305个历史位置，核对所有旧样本及缺件、不同类别和双市场。')
def init(db):
    pins={}
    sources(db,pins,[(SHOW,SHOW_HASH,[('判定','ds'),('正文','doc'),('隐藏字段','hidden')]),(SRC,SRC_HASH,[('原件','docs')]),
       (ANCHOR,ANCHOR_HASH,[('观察定位','ar'),('受理位置','pt'),('申报交易线索','sig')]),(VCHECK,VC_HASH,[('相邻受理','chart')])])
    check(sha(UR)==U_HASH,'历史样本');pins[str(UR)]=U_HASH
    q=db.execute
    seen=Counter();tags=Counter();other=[];ident=defaultdict(list)
    for rel,dig,meta in q("select rel,hash0,meta from docs where status0='PRESENT' order by rel").fetchall():
        p=ROOT/rel;m=Path(str(p)+'.json')
        check(p.resolve().is_relative_to(ROOT.resolve()) and sha(p)==dig and sha(m)==meta,'原件指纹')
        rec=read(m);pins[str(p)]=dig;pins[str(m)]=meta
        check(rec['url']=='https://www.sec.gov/Archives/edgar/data/'+rel and rec['sha256']==dig and rec['bytes']==p.stat().st_size,'下载记录')
        raw=p.read_text()
        t=Tags();t.feed(raw);t.close()
        check(not t.depth and not t.item,'标签边界')
        tags.update((rel,*x) for x in t.fields)
        for n,c in rawrows(raw):
            if len(c)<3:continue
            sym=c[1].strip('“”');mkt=''.join(c[2:])
            if not re.fullmatch('[a-z0-9.-]{1,14}',sym) or not re.search('nasdaq|nyse|newyorkstockexchange|chicagostockexchange',mkt):continue
            key=(rel,c[0],sym,mkt)
            if sym=='cviiws' and c[0]=='warrants' and rel=='1828248/000110465924090907/tm2422024d1_8k.htm':
                check(re.search(r'CVII\s+WS',html.unescape(re.sub('<[^>]+>','',raw))),'权证代码')
                other.append((rel,n,c[0],'CVII WS',mkt));continue
            seen[key]+=1;ident[rel,sym].append((c[0],mkt))
    check(len(other)==1 and seen==Counter((r,norm2(v),s.lower(),norm2(m)) for r,v,s,m in q('select rel,title,sym,market from doc').fetchall()),'封面双向')
    check(tags==Counter(q('select rel,context0,tag,market from hidden').fetchall()),'隐藏双向')
    q("create temp table contrast(rel varchar,pos0 int,title varchar,symbol0 varchar,market varchar)")
    db.executemany("insert into contrast values(?,?,?,?,?)",other)
    old={(r['adsh'],r['anchor']):r for r in read(UR)['proof'] if r['sample']=='MARKET'}
    result=[]
    for ad,j,rel,title,sym,cx,mkt,prior in q('select adsh,anchor,rel,title0,sym0,context,venue0,prior_only from ds order by 1,2').fetchall():
        rows=ident[rel,sym.lower()];v=norm2(title)
        matched=[x for a,x in rows if a==v]
        nas=any('nasdaq' in x for x in matched)
        missing=not any(a==v for a,x in rows)
        if prior:kind='EXISTING_ADJUSTMENT'
        elif not rows:kind='NO_VISIBLE_ROW'
        elif missing and any(a.startswith(v+',$') for a,x in rows):kind='TITLE_SHORT'
        elif nas and any('nasdaq' not in x for x in matched):kind='MULTI_MARKET'
        elif nas:kind='HIDDEN_MISMATCH' if any(r==rel and t==cx and value==mkt for r,t,_,value in tags) else 'DISPLAY_MISMATCH'
        elif matched and 'notesdue' in v and any('commonstock' in a and 'nasdaq' in x for a,x in rows):kind='DISTINCT_DEBT'
        elif matched:kind='OTHER_VISIBLE'
        else:raise ValueError(ad)
        previous=old.pop((ad,j),None)
        if previous:check(previous['source']==rel and previous['symbol']==sym and previous['market']==mkt,'原样本')
        result.append((ad,j,kind,previous and previous['state'],len(rows),len(matched)))
    check(not old,'旧件')
    q("create temp table audit(adsh varchar,anchor bigint,reason varchar,legacy varchar,n_rows int,n_match int)")
    db.executemany('insert into audit values(?,?,?,?,?,?)',result)
    return pins
def assess(db):
    q=db.execute
    def facts(s):return [list(x) for x in q(s).fetchall()]
    q("""create temp table universe as select s.* from sig s semi join
       (select distinct id,asof_day from ar where not outside0) a on a.id=s.id and s.dt=a.asof_day
       where s.venue0 not in ('NONE','NASDAQ')""")
    q("""create temp table decision as select s.id,s.adsh,s.anchor,s.dt,s.sym,s.company,s.title0,s.venue0,s.timing,
        s.lo0,s.hi0,s.stamp0,s.cutoff,d.rel path0,d.route0,d.class0,b.legacy,b.n_rows,b.n_match,p.ref,ch.until0,false eligible
        from universe s join ds d using(adsh,anchor,id,company,title0,venue0) join audit b using(adsh,anchor)
        left join pt p on p.id=s.id and p.lo0=s.lo0 and p.dt=s.dt and p.stamp0=s.stamp0
        left join chart ch on ch.id=p.id and ch.ref=p.ref and ch.stamp0=p.stamp0
        where d.class0=b.reason and s.sym=d.sym0 and (p.ref is null or ch.ref is not null)""")
    check(facts("select count(*) from universe")==[[305]] and facts("""select count(*),count(distinct(adsh,anchor)),count(legacy),count(ref),
        countif(ref is null and sym='GM'),countif(legacy='NO_ROW' and n_rows>0 and sym='IONS') from decision""")==[[305,305,35,304,1,1]],'判定')
    q("""create temp table impact as select a.id,a.d,a.monthly,a.asof_day,a.outside0,a.ref,a.rel,a.kind,a.adjustment,
        r.class0,count(*) tag_count,bool_and(a.asof_day>=r.dt and a.asof_day>=r.lo0 and a.asof_day<r.hi0) fits,false eligible
        from ar a join decision r using(id,ref) group by all""")
    check(not facts("""select 1 from impact where fits is not true or outside0 or (class0='EXISTING_ADJUSTMENT' and not adjustment)
        union all select 1 from impact group by id,d,monthly having count(*)<>1"""),'观察')
    return dict(visible=facts('select count(*) from doc'),hidden=facts('select count(*) from hidden'),controls=facts('select count(*) from contrast'),
        grouped=facts("""select class0,count(*),count(distinct adsh),count(legacy),count(distinct ref),
        countif(route0='CHAIN_OVERLAP') from decision group by 1 order by 1"""),
        links=facts("""select class0,count(*),countif(monthly),countif(rel='SAME_SESSION'),countif(adjustment),
         count(distinct id),sum(tag_count)::bigint from impact group by 1 order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("交叉验收","decision","adsh,anchor"),("观察位置","impact","id,d,monthly"),("其他股类","contrast","rel,pos0")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
