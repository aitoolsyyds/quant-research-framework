"""Recheck every dual reference bar from raw files and compare each field to both ranges."""
from decimal import Decimal as D
from datetime import datetime
from zipfile import ZipFile
from bisect import bisect_left
from collections import defaultdict
from research_pair_fields import REPORT as BOTH,BRANCH,CAL,csv,gzip
from governance import SNAP
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'双侧原行与价格范围'
REPORT=DEST/'双侧原始行情复核.json'
POLICY=dict(BASE,目标='对所有两侧均有有效独立行情的主档日重读D003与两个原始CSV，核实各价及相对另一证券的区别。',
 输入='实际交易日历、已冻结配对、带原行号的独立源、D003和先前配对结果。',
 范围='全部双侧有效对照，含无成交与身份待核。其余日仅重建区间，不以缺参考认错。',
 判断规则='十进制逐行复算开盘收盘，引入最高最低范围交叉检查。只要自身价格范围也能容纳该价就保留不确定性。双方区间不交且本侧四价完全匹配另一侧时优先核实身份。',
 业务边界='价同、量同、四价同与交易所身份分别检查。价格在范围外不一定是错价。当前资料不自动证明复权时点、披露和许可。',
 输出='原件位置、字段比较与正常对照，供资格与独立标签程序分别查阅。',
 独立验收='交易历按二分定位分离日期；原始压缩包流式读取。按永久编号和有效代码复核成对字段。验证不匹配、同价、缺证、价格范围边界和未调价限制。',
 完成条件='所有双侧有效引用有原件、日期与匹配结论。输出和原键相等，无改值。')
def init(db):
    q=db.execute
    pins={str(BOTH):'d31d6adec68b2db8f856c2a2f032766583b429ac06597924f0ffa24d08085225',
        str(SNAP):'de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df'}
    check(all(sha(Path(p))==h for p,h in pins.items()),'来源版本')
    doc=read(BOTH)
    for name,t in [('配对','pairs'),('两侧价格','bars')]:
        p=BOTH.parent/(name+'.parquet');pins[str(p)]=doc['files'][p.name]
        db.read_parquet(str(p)).create_view(t)
    pins[str(CAL)]=doc['source'][str(CAL)]
    archive=Path(read(SNAP)['stocks']['path'])
    pins[str(archive)]='9db688e2fea11b434d85dfc001833dd5034c11b2fb0c59e0d863ebe8b1ab3a36'
    check(all(sha(Path(p))==h for p,h in pins.items()),'原件版本')
    with gzip.open(CAL,'rt') as f:dates=[r['session_date'] for r in csv.DictReader(f) if '2014'<=r['session_date']<='2026-02-03']
    rows={(i,s):ds for i,s,ds in q("""select source_line,side0,list(dt order by dt) from bars
        where not early_day group by 1,2""").fetchall()}
    for i,lo,hi in q('select source_line,d,other_end from pairs').fetchall():
        for s in ('UNIT','MAIN'):
            check(rows.pop((i,s),[])==dates[bisect_left(dates,lo):bisect_left(dates,hi)],'交易轴')
    check(not rows and q("select count(*) from bars where early_day and id=645000 and dt='2025-10-02'").fetchall()==[(1,)],'分离前')
    q("""create temp table audit0 as select b.*,if(b.side0='MAIN',p.ticker,p.unit_ticker) code
      from bars b join pairs p using(source_line) where dual_ref""")
    refs=defaultdict(set)
    for sym,line in q("select sym,sl from audit0 union select peer_sym,kl from audit0").fetchall():refs[sym].add(line)
    tape={}
    for sym,want in refs.items():
        p=(BRANCH/'raw/kibot/raw'/(sym+'.csv')).resolve()
        pins[str(p)]=doc['source'][str(p)]
        check(sha(p)==pins[str(p)],'独立文件')
        with p.open() as f:
            for n,r in enumerate(csv.reader(f),1):
                if n not in want:continue
                want.remove(n)
                st=datetime.strptime(r[0],'%m/%d/%Y').date().isoformat()
                values=tuple(map(D,r[1:]));o,h,l,c,v=values
                check(0<l<=min(o,c)<=max(o,c)<=h and v>0,'独立行情范围')
                tape[sym,n]=(st,values)
        check(not want,'独立价缺行')
    targets=defaultdict(set)
    for sym,dt in q('select distinct code,dt from audit0').fetchall():targets[sym.encode()].add(dt.encode())
    stock={}
    with ZipFile(archive) as z,z.open(z.namelist()[0]) as f:
        check(f.readline().strip()==b'ticker,date,open,high,low,close,volume,closeadj,closeunadj,lastupdated','表头')
        for j,row in enumerate(f,2):
            k=row.index(b',');symbol=row[:k]
            if symbol not in targets:continue
            day=row[k+1:k+11]
            if day not in targets[symbol]:continue
            values=row.decode().strip().split(',')
            key=values[0],values[1]
            check(key not in stock,'D003重键')
            stock[key]=j,tuple(map(D,values[2:7])),D(values[8])
    check(j==45761472,'D003分母')
    out=[]
    for r in q('select * from audit0').fetchall():
        a=dict(zip([col[0] for col in db.description],r))
        day=a['dt'];key=a['code'],day
        t1,own=tape[a['sym'],a['sl']];t2,alt=tape[a['peer_sym'],a['kl']]
        check(day==t1==t2 and (own[0],own[3],own[4])==(a['own_o'],a['own_c'],a['own_v'])
              and (alt[0],alt[3],alt[4])==(a['alt_o'],a['alt_c'],a['alt_v']),'参考价')
        if key not in stock:
            check(a['px'] is None and a['basis'] in ('ABSENT','IDENTITY'),'缺行')
            continue
        j,bar,raw=stock[key]
        o,h,l,c,v=bar;unscaled=(raw==c)
        check(a['px']==raw and a['vol']==v and a['op']==(o if unscaled else None),'原始字段')
        if a['basis']!='COMPARABLE':continue
        check(v>0 and 0<l<=min(o,c)<=max(o,c)<=h and a['identity_ok'],'可比较')
        def compare(price,pos):
            if price is None:return 'SCALE_REVIEW'
            if own[pos]==alt[pos]:return 'SAME_BOTH' if price==own[pos] else 'BOTH_DIFFER'
            if price==own[pos]:return 'OWN'
            return 'PEER' if price==alt[pos] else 'NEITHER'
        check((compare(a['op'],0),compare(raw,3))==(a['open_match'],a['close_match']),'独立比较')
        outside=lambda x:not own[2]<=x<=own[1]
        out.append((a['source_line'],a['id'],day,j,unscaled and outside(o),outside(raw),
            own[1]<alt[2] or alt[1]<own[2],unscaled and bar[:4]==own[:4],unscaled and bar[:4]==alt[:4],
            v==own[4],v==alt[4],unscaled and (l>own[1] or h<own[2])))
    q("""create temp table checks as select unnest(?) source_line,unnest(?) id,unnest(?) dt,unnest(?) raw_line,
      unnest(?) outside_open,unnest(?) outside_close,unnest(?) separate_ranges,
      unnest(?) own_bar,unnest(?) other_bar,unnest(?) own_volume,unnest(?) other_volume,unnest(?) misses_own_range""",
      [list(x) for x in zip(*out)])
    return pins
def assess(db):
    q=db.execute
    q("""create temp table results as select c.*,a.side0,a.sym,a.peer_sym,a.sl,a.kl,a.open_match,a.close_match,a.op is not null comparable_open,
          false eligible from checks c join audit0 a using(source_line,id,dt)""")
    check(q("select count(*),count(distinct(id,dt)),countif(eligible) from results").fetchall()==[(16332,16332,0)],'键')
    return [list(x) for x in q("""select side0,count(*),countif(open_match='PEER'),countif(close_match='PEER'),
       countif(open_match='PEER' and outside_open),countif(close_match='PEER' and outside_close),
       countif(other_bar and separate_ranges),countif(other_bar and separate_ranges and other_volume),
       countif(own_bar and separate_ranges),countif(misses_own_range) from results group by 1 order by 1""").fetchall()]
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('日线独立复核','results','source_line,dt,side0')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
