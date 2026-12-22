"""Offline independent replay of historical usage, report controls and isolated post-decision overlaps."""
from research_pair_labels import (REPORT as TARGET,IMP,EARLIER,LABEL,RAW,prepare,CAL,csv,gzip)
from research_pair_cnms import REPORT as REG,ROOT,BOTH
from research_class_covers import RAW as SEC,PACKAGE,lookup,ZipFile
from review_amounts import clean
from datetime import datetime
from collections import defaultdict
import re
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
DEST=OUT/'双侧独立验收'
REPORT=DEST/'用途及开盘独立验收.json'
POLICY=dict(BASE,目标='独立重建决策日、实际输入位置和收益观察时段。用两份发行人披露查三条双代码均报送且匹配另一方量价的记录。',
 输入='只读冻结交易历、证券对照、原模型日和收益日期、40份日报、发行人受理目录和原件。固定两个对手的代码。禁止从本回执向特征反写。',
 判断规则='按交易日整数序号重建反向位置。监管日报只按原始代码核是否报送。发行人按当时受理号核对，不用最新CIK替代。量价同侧和同日报送不作错价确认。',
 业务边界='每日收盘不代表开盘。日频无退出设定，未补造。未来信息保留在事后目录。仅验证证据之间的关系，不推断收益。',
 输出='双侧申报定位、分层交集、真实分母、对照及限制。仅用于事后审查。',
 独立验收='Python集合和交易日索引独立对照前序SQL，检查漏行、额外、重复键、上一日、双代码、跨年和组合证券反例。按首次公示的原句分别核实主体及事件日期。',
 完成条件='全部重点键均可反查。独立程序与原键逐项相等，前瞻信息不出隔离目录。')
PINS={TARGET:'e89eea4cbc6407c301f76d1c1ae3838c497507a2c74e0d51a49835278b0ef8ad',
 IMP:'703e93894374cf561705594ddb8b43565358e6fcfc85a31c82901ae4a30aaef1',
 RAW:'cf7446dfe34acd643de4dbc0c5790d9e2b450f6aa6a0455e2a5f674139354eec',
 REG:'a2733e8817dfef6bd34f6d7fbe6169629c57284f1d1925f486821bb82b4fa625',
 BOTH:'d31d6adec68b2db8f856c2a2f032766583b429ac06597924f0ffa24d08085225',
 LABEL:'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107'}
DOCS={'TMTS':('1822553/000121390020034003/ea129111ex99-1_spartacus.htm','a977e5268aa357cf061bbf64f44a17e39c76fcfcbd7799d5b27386d413b185a5',
 'commencing November 2, 2020','2020-11-02','2020-10-29T20:50:15.000Z'),
 'INAC':('2063816/000121390025065338/ea0249409-8k_indigoacq.htm','94bf65786a3d8b0be4af1a815e193331581fb7e316dab530483f208354673ad9',
 'commencing on or about July 30, 2025','2025-07-30','2025-07-18T12:07:28.000Z')}
def init(db):
    pins=prepare(db)
    for p,h in PINS.items():
        check(sha(p)==h,'上游');pins[str(p)]=h
    for ref,name,view in [(IMP,'四项用途位置','kk'),(IMP,'资格日位置','positions'),(TARGET,'逐日标签位置','ll'),
       (TARGET,'重点标签观察','terms'),(LABEL,'端点核查','endpoints'),(RAW,'日线独立复核','raw0'),
       (REG,'报送对照','cnms'),(BOTH,'配对','pairs')]:
        p=ref.parent/(name+'.parquet');pins[str(p)]=read(ref)['files'][p.name]
        check(sha(p)==pins[str(p)],'明细');db.read_parquet(str(p)).create_view(view)
    from research_class_covers import SCOPE
    check(sha(SCOPE)=='138a797a617537c2b16bc13fe62e61f1441a1d212721dff078d0edd290cee5ff','受理依据')
    pins[str(SCOPE)]=sha(SCOPE);pins[str(PACKAGE)]=read(SCOPE)['source'][str(PACKAGE)]
    check(sha(PACKAGE)==pins[str(PACKAGE)],'受理包')
    q=db.execute
    catalog=[]
    with ZipFile(PACKAGE) as z:
        for sym,(path,h,marker,day,stamp) in DOCS.items():
            f=SEC/path;check(sha(f)==h,'文件');pins[str(f)]=h
            plain=clean(f.read_text(errors='replace'))
            issuer=int(path.split('/')[0])
            record,=[r for r in lookup(z,issuer) if r[3].split('/')[:2]==path.split('/')[:2] and r[1]=='8-K']
            check(marker in plain and all(re.search(r'\b'+s+r'\b',plain) for s in [sym,sym+'U'])
             and 'separately trade' in plain and record[4]==stamp,'披露')
            catalog.append((sym,path,issuer,day,stamp))
    q('create temp table doc as select unnest(?) sym,unnest(?) filename,unnest(?) issuer,unnest(?) event_day,unnest(?) stamp',
      [list(s) for s in zip(*catalog)])
    q("""create temp table issuer_ref as select c.id,c.dt,c.sym,c.peer_sym,c.own_line,c.other_line,
       d.filename,d.issuer,d.event_day,d.stamp,p.cik master_cik,
       d.issuer is distinct from p.cik::int issuer_gap,false eligible
       from cnms c join doc d using(sym) join pairs p on c.source_line=p.source_line and c.id=p.id
       and c.peer_sym=p.prior_sym and c.sym=p.new_sym and p.d=d.event_day
       where c.priority and c.reported_own and c.reported_other and c.volume_like_other
         and d.event_day<=c.dt and left(d.stamp,10)<c.dt""")
    check(q("select count(*),count(distinct(id,dt)),countif(issuer_gap) from issuer_ref").fetchall()==[(3,3,2)],'主体')
    verified=0
    for dt, in q("select distinct dt from cnms").fetchall():
        p=ROOT/('CNMSshvol'+dt.replace('-','')+'.txt');pins[str(p)]=read(REG)['source'][str(p)]
        check(sha(p)==pins[str(p)],'日报')
        rows=p.read_bytes().splitlines()
        contents={r.split(b'|')[1].decode():(n,r.split(b'|')[4].decode()) for n,r in enumerate(rows[1:-1],2)}
        check(len(contents)==len(rows)-2,'重复代码')
        for s,k,l,m,a,b in q('select sym,peer_sym,own_line,other_line,own_total,other_total from cnms where dt=?',[dt]).fetchall():
            check(contents.get(s,(None,None))==(l,a) and contents.get(k,(None,None))==(m,b),'日报定位');verified+=1
    check(verified==838,'控制总数')
    return pins
def same(actual,expected,msg):
    observed=set(actual)
    check(len(actual)==len(observed) and observed==expected,msg+' '+str((len(actual),len(expected),len(observed-expected),len(expected-observed))))
def assess(db):
    with gzip.open(CAL,'rt') as f:days=[r['session_date'] for r in csv.DictReader(f) if '2014'<=r['session_date']<='2026-02-03']
    ix={d:i for i,d in enumerate(days)}
    ends=list({d[:7]:d for d in days}.values());month={d:i for i,d in enumerate(ends)}
    q=db.execute
    points=defaultdict(set);priority=defaultdict(set)
    for i,dt,hot in q('select id,dt,other_bar and separate_ranges from raw0').fetchall():
        points[i].add(ix[dt])
        if hot:priority[i].add(ix[dt])
    roles=set();hits=set();labels=set();groups=defaultdict(set)
    obs=q("""select p.id,p.d,p.monthly,p.asof_day,e.entry,e.exit_day from panel p join endpoints e using(id,d,monthly)
       where p.id in (select id from raw0)""").fetchall()
    for i,d,m,a,entry,ex in obs:
        x=ix[d];j=x if m else x+1
        check(a==days[j] and entry==days[x+2] and ex==(days[x+22] if m else None),'时间线')
        if j in points[i]:
            hits.add((i,d,m,a))
            if j in priority[i]:
                for purpose in (('MOM12_1','GP_AT') if m else ('ROC10','NATR14')):roles.add((i,d,purpose,a,'POOL'))
        for z in range(j,x+(23 if m else 3)):
            if z not in points[i]:continue
            slot='DECISION' if z==j else 'BEFORE_ENTRY' if z==x+1 else 'ENTRY' if z==x+2 else 'EXIT' if z==x+22 else 'INSIDE'
            labels.add((i,d,m,days[z],slot,z in priority[i]))
            if z in priority[i]:groups[i,d,m].add(slot)
        if not priority[i]:continue
        for z in priority[i]:
            if m:
                if days[z] in month and 1<=month[d]-month[days[z]]<=12:roles.add((i,d,'MOM12_1',days[z],'MONTH_END'))
            else:
                if x-z in (0,10):roles.add((i,d,'ROC10',days[z],'LAG' if z<x else 'CLOSE'))
                seed=0 if d<'2018' else ix['2018-01-02']
                if seed<=z<=x:roles.add((i,d,'NATR14',days[z],'SEED' if z==seed else 'RECURSION'))
    same(q("select id,d,monthly,dt from positions where d is not null").fetchall(),hits,'判定')
    same(q("""select id,d,purpose,dt,'POOL' from kk where pool union all
       select id,d,purpose,dt,quote_role from kk where quote_role is not null""").fetchall(),roles,'用途')
    same(q('select id,d,monthly,dt,slot,priority from ll').fetchall(),labels,'标签时段')
    same(q('select id,d,monthly,admission,before_entry,entry_hit,inside_hit,exit_hit from terms').fetchall(),
      {k+tuple(s in g for s in ('DECISION','BEFORE_ENTRY','ENTRY','INSIDE','EXIT')) for k,g in groups.items()},'逐观察')
    return dict(raw_scope=len(obs),decision=len(hits),roles=len(roles),labels=len(labels),priority_labels=len(groups),
       issuer_rows=q("select count(*) from issuer_ref").fetchall()[0][0],cnms=838,
       by_evidence=[list(x) for x in q("""select c.reported_own and c.reported_other both_reported,
        count(distinct(k.id,k.d)),count(distinct(k.id,k.d)) filter(where k.quote_role is not null),
        count(distinct(k.id,k.d)) filter(where k.pool),count(distinct(k.id,k.d)) filter(where c.volume_like_other)
        from kk k join cnms c using(id,dt) where k.purpose='ROC10' group by 1 order by 1""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('历史发行人定位','issuer_ref','id,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
