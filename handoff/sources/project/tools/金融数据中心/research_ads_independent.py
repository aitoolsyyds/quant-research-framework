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
from research_ads_conversion import REPORT as CONV,PREV,sources,RAW,ROOT
from sec_class_prices import CAL,csv,gzip
from collections import defaultdict,Counter
from html import unescape
import calendar
DEST=OUT/'转换日期独立复验'
REPORT=DEST/'四组输入和收益日期复核.json'
POLICY=dict(BASE,目标='独立重建三次股类转换的事件、所有受影响的候选历史用途与收益观察日，单列当时可用性。',
 范围='全三组历史时段，全部实际引用点及先于转换、跨转换、仅旧价格、新报价四类对照。',
 输入='公告、申报、原交易日历、全部2019–2025年价格分区、历史观察和旧试算引用、先前复验清单。',
 判断规则='独立解析交易所和申报条款，按交易日序号和前12个月末重建价格引用。价格引用与新快照按历史键匹配，零量和跨期分别统计。保留未形成旧数值的观察。',
 输出='逐键复核、按原用途去重复验并集和收益日期对照。不把候选范围当作已确认资格。',
 独立验收='核对各用途和月末日频时钟分母、前后端点、零成交、纯旧输入和新旧分母。仅作事后质量证据，未授权发布。')
def init(db):
    pins={}
    sources(db,pins,[(CONV,'4fc21163fd730464d38f643353256cc57936625e7a8c2165acb1c11673dcdbb6',
        [('证券变更','b'),('用途复查','v'),('旧输入','r'),('收益日期','l')]),
        (PREV,'89545bd60d0c6954d5e2132a7e3e2d494e8e474ac250e2e6018ebef2420f4d1b',[('复验并集','pq')])])
    prior=read(CONV)['source']
    def pin(p):
        check(sha(p)==prior[str(p)],'重读 '+p.name);pins[str(p)]=prior[str(p)];return p
    with gzip.open(pin(CAL),'rt') as f:ds=[z['session_date'] for z in csv.DictReader(f)]
    check(ds==sorted(set(ds)),'重复交易日')
    from research_span import STOCKS
    files=[k for k in read(pin(STOCKS))['files'] if re.search('year=(?:2019|202[0-5])/',k)]
    for k in files:pin(Path(k))
    db.read_parquet(files,hive_partitioning=False).create_view('px')
    def plain(p):
        return ' '.join(unescape(re.sub('<[^>]*>',' ',pin(p).read_text(errors='replace'))).split())
    windows={}
    for s,ref,r,eff,before,after,ratio in db.execute('select distinct sym,alert,filing,effective,before0,after0,units from b').fetchall():
        x=plain(RAW/(ref+'.html'));y=plain(ROOT/r)
        m=re.search(r'Current CUSIP:\s*(\w+) New CUSIP:\s*(\w+) Symbol:\s*(\w+) Ratio of .*?every \w+ \((\d+)\).*?Effective Date: (?:Tuesday, )?(\w+ \d+, \d{4})',x)
        check(m and m.groups()[:4]==(before,after,s,str(ratio)) and datetime.strptime(m[5],'%B %d, %Y').date().isoformat()==eff,'生效日 '+s)
        if s=='CNTB':
            found=re.search(r'Effective (\w+ \d+, \d{4}), we terminated our American Depositary',y)
            check(ratio==1 and 'one-for-one' in y,'注销')
        else:
            found=re.search(r'On (\w+ \d+, \d{4}) \((?:the )?.{0,4}Effective Date',y)
            check(re.search(r'one share of .{0,70}common stock.{0,55}for every '+str(ratio)+' ADSs',y,re.I),'换股')
        windows[s]=(datetime.strptime(found[1],'%B %d, %Y').date().isoformat(),eff)
    check(len(windows)==3,'事件数')
    return pins,ds,windows
def audit(db,ds,windows):
    q=db.execute;di={d:i for i,d in enumerate(ds)}
    me=sorted({d[:7]:d for d in ds}.values());mi={d:i for i,d in enumerate(me)}
    bars={}
    for s,d,p,volume in q("select ticker,date,closeadj,volume from px where ticker in ('RCEL','IXHL','CNTB')").fetchall():
        check((s,d) not in bars,'重复');bars[s,d]=(Decimal(p),Decimal(volume))
    zero=set()
    for s,(legal,eff) in windows.items():
        start=min(d for k,d in bars if k==s and d>=eff and bars[k,d][1]>0)
        zero.update((s,d) for k,d in bars if k==s and legal<=d<=start and not bars[k,d][1])
    refs=defaultdict(list)
    for s,d,u,t,v,h in q('select sym,d,purpose,dt,original_price,source_row from r order by dt').fetchall():
        refs[s,d,u].append((t,v,h))
    expected=set()
    for s,lo in q('select distinct sym,lo from l').fetchall():
        expected.update((s,d,False) for d in ds if d<='2025-12-31' and ds[di[d]+1]>=lo)
        expected.update((s,d,True) for d in me if lo<=d<='2025-12-31')
    seen=set()
    for s,d,m,a,en,ex,hit,held,z in q('select sym,d,monthly,asof_day,entry,exit_day,spans_market,held_across,zero_endpoint from l').fetchall():
        i=di[d];eff=windows[s][1]
        check((s,d,m) not in seen and (a,en,ex)==(ds[i+int(not m)],ds[i+2],ds[i+22] if m else None),'观察日期')
        check((a<eff<=(ex or en),bool(ex and en<eff<=ex),any((s,x) in zero for x in [en,ex]))==(hit,bool(held),z),'标签')
        seen.add((s,d,m))
    check(expected==seen,'日历应有行 '+str(sorted(expected^seen)[:3]))
    counts=Counter();out=[]
    for i,s,d,m,a,u,val,cross,edge,gap,old,pr,first,miss,state in q("""select id,sym,d,monthly,asof_day,purpose,valued,cross_market,
        zero_edge,legal_gap,old_only,price_review,first_input,gap0,old_state from v""").fetchall():
        legal,eff=windows[s]
        details=[]
        if u in ('ROC10','MOM12_1'):
            days0=me[mi[d]-12:mi[d]] if m else [ds[di[d]-10],d]
            raw=refs.pop((s,d,u))
            check([t for t,v,h in raw]==days0,'输入日期')
            if val:
                for t,v,h in raw:
                    check(h is not None and v is not None and (s,t) in bars and Decimal(str(v))==bars[s,t][0],'价格 '+str((s,t,v)))
                    counts['points']+=1
            flags=[len({dt>=eff for dt in days0})==2,any((s,t) in zero for t in days0),any(legal<=t<eff for t in days0),a>=eff and all(t<eff for t in days0)]
            check(flags==[cross,edge,gap,old] and bool(pr)==bool(val and any(flags[:3])),'跨边界')
            details=[code for code,flag in zip(['CROSS','CARRY','TRANSITION','OLD_ONLY'],flags) if flag]
        elif u=='GP_AT' and val and first and first<eff<=a:details=['REPORT_BEFORE']
        elif u=='NATR14':check(not val and first==miss and state=='SEED_BEFORE_FIRST','缺种子')
        if a<eff:details.append('CHECK_OLD_CLASS' if a<legal else 'CHANGE_DAY')
        out.append((i,s,d,m,a,u,val,'+'.join(details) or 'CONTROL',bool(details),bool(val and details),False))
    check(not refs and len(out)==2*len(expected),'键')
    q("""create temp table actual(id int,sym varchar,d varchar,monthly boolean,asof_day varchar,purpose varchar,valued boolean,
        flags varchar,investigate boolean,has_old_value boolean,eligible boolean)""")
    db.executemany('insert into actual values(?,?,?,?,?,?,?,?,?,?,?)',out)
    q("""create temp table merged as select id,d,asof_day,purpose,true previous0,false eligible from pq
      union all select id,d,asof_day,purpose,false,false from actual anti join pq using(id,d,asof_day,purpose) where investigate""")
    q("""create temp table focus as select id,sym,d,monthly,asof_day,entry,exit_day,spans_market,held_across,zero_endpoint,false usable
         from l where spans_market or zero_endpoint""")
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    check(facts("select count(*)-count(distinct(id,d,purpose)) from merged")==[[0]],'并集')
    return dict(points=counts['points'],dates=len(seen),cases=facts("""select purpose,count(*),countif(investigate),countif(has_old_value),
       countif(has_old_value and asof_day>=effective),countif(has_old_value and contains(flags,'CARRY')) from actual join
       (select distinct id,effective from b) using(id) group by all order by 1"""),
       labels=facts('select count(*),countif(held_across),countif(zero_endpoint) from focus'),
       union0=facts('select count(*),countif(previous0),countif(not previous0) from merged'))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,ds,windows=init(db);stats=audit(db,ds,windows)
        files=persist(db,Path(tmp),[('逐键核对','actual','id,d,purpose'),('复验并集','merged','id,d,purpose'),('标签边界','focus','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
