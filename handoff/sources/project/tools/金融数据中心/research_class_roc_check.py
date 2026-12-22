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
from research_class_roc import REPORT as PAIR,BRANCH,LEDGER,sources
from research_unknown_windows import CAL,NOTE,UN,SRC,gzip,csv
from collections import defaultdict
DEST=OUT/'切换日前后独立行情复核'
REPORT=DEST/'按原始日线和日历复核.json'
POLICY=dict(BASE,目标='复验ROC两端的股类风险分组，不把单侧报价认定为已确认的转换。',
 范围='全部7937条旧键、两端报价、独立文件及原缺失，单独核对双端双报价。',
 输入='旧日历，原始Kibot CSV，旧试算、股票池历史标记与发行人依据。',
 判断规则='按原始CSV代码加日期精确取值，以十进制未调整收盘比较；只有两日都有两价且各自不同才能区分同价巧合。',
 容差='十进制精确相等，同价与无价单列。日期按交易日历跨年检索。',
 业务边界='线索仅供风险排队。原始成交范围、证券身份或历史到达缺证均不认定修正。不得由此扩大正式使用。',
 输出='双侧覆盖、单侧线索、对照与缺口，旧值为空单独保留。',
 独立验收='独立查两个交易日期、文件位置与四种报价，直接从CSV重判类别并与全体既有键比较。')
def init(db):
    pins={}
    sources(db,pins,[(PAIR,'4dd7cfc3ca992d6d95de73e25c3648743345184b729d10d924a590dd3da185b9',
        [('原行','kb'),('两端','legs'),('分组','pairs')])])
    ref=read(PAIR)['source']
    for p,h in [(CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'),(LEDGER,ref[str(LEDGER)])]:
        pins[str(p)]=sha(p);check(h==pins[str(p)],p.name)
    expected=defaultdict(dict);quotes={}
    for sym,dt,exists,j,c,v in db.execute('select * from kb').fetchall():
        expected[sym][dt]=(exists,j,c,v)
    with LEDGER.open() as f:
        known={r['symbol']:r for r in map(json.loads,f) if r['adjustment_mode']=='raw' and r['symbol'] in expected}
    for s,dates in sorted(expected.items()):
        p=BRANCH/'raw/kibot/raw'/(s+'.csv');actual={}
        if s in known:
            pins[str(p)]=sha(p);check(pins[str(p)]==ref[str(p)]==known[s]['sha256'],'报价文件')
            with p.open() as f:
                for i,r in enumerate(csv.reader(f),1):
                    m,d,y=r[0].split('/');dt=f'{y}-{m}-{d}'
                    if dt not in dates:continue
                    check(dt not in actual,'重复')
                    actual[dt]=(True,i,r[4],r[5]);quotes[s,dt]=Decimal(r[4])
        else:check(not p.exists(),'无记录')
        for d,v in dates.items():check(actual.get(d,(s in known,None,None,None))==v,'原行')
    check(len(quotes)==3204,'独立行情')
    with gzip.open(CAL,'rt') as f:days=[a['session_date'] for a in csv.DictReader(f)]
    earlier=dict(zip(days[10:],days))
    endpoints={}
    for i,d,dt,s,u,lo,hi,pos,raw,ticker,expected,hint in db.execute('select id,d,dt,share0,unit0,lo,hi,pos,raw0,ticker,expected,hint from legs').fetchall():
        a,b=quotes.get((s,dt)),quotes.get((u,dt));r=Decimal(raw) if raw is not None else None
        if pos is None or r is None:k='NO_PRICE'
        elif ticker!=expected and expected is not None:k='MASTER_CHANGE'
        elif not lo or not lo<=dt<hi:k='NO_MAP'
        elif a==r==b:k='SAME'
        elif a==r:k='SHARE'
        elif b==r:k='UNIT'
        elif a is None and b is None:k='NO_REFERENCE'
        else:k='DIFFERENT'
        check(k==hint,'独立十进制')
        endpoints[i,d,dt]=(k,a is not None and b is not None)
    rec=[]
    for i,d,day,kind,valued,dual1,dual2 in db.execute('select id,d,lagday,kind,valued,dual_lag,dual_current from pairs').fetchall():
        check(earlier[d]==day,'日历')
        a,t=endpoints.pop((i,d,earlier[d]));b,w=endpoints.pop((i,d,d))
        mode={('UNIT','SHARE'):'UNIT_TO_SHARE',('SHARE','UNIT'):'SHARE_TO_UNIT',('SHARE','SHARE'):'BOTH_SHARE',('UNIT','UNIT'):'BOTH_UNIT'}
        current=mode.get((a,b),'UNRESOLVED') if valued else 'NO_VALUE'
        check(current==kind and (t,w)==(dual1,dual2),'分层')
        rec.append((i,d,current,t and w))
    check(len(rec)==7937 and not endpoints,'全量')
    db.execute('create temp table v as select unnest(?) id,unnest(?) d,unnest(?) kind,unnest(?) both0',[list(x) for x in zip(*rec)])
    return pins
def assess(db):
    db.execute("""create temp table focus as select l.*,p.kind,p.both0 from legs l join v p using(id,d)
         where p.both0 or l.tier='CLASS_PRICE'""")
    return dict(results=[list(x) for x in db.execute("select kind,count(*),countif(both0) from v group by all order by 1").fetchall()],
       cases=[list(x) for x in db.execute("""select distinct share0,d from focus where kind='UNIT_TO_SHARE' and both0 order by 1,2""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('独立分类','v','id,d'),('双侧及原疑点','focus','id,d,side0')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
