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
OUT=WORK/'V2.2收益观察输入'/sha(SCRIPT)[:16]
from research_separation_audit import EV,POST,HISTORY,open_archive,OLDEST,LATEST,archives,STOCKS,BRANCH
from research_separation_axis import inputs,CAL,csv,gzip,sources
from research_separation_replay import REPORT as RR,OUTCOMES
from research_separation_events import SNAP
from research_separation_label import LABEL
from research_unit_siblings import REPORT as SIB
DIGEST='15e5ac3041c6d0bee8cd3bcbc20cfc90e9ee3eec4816e7d6caad618332dd73bb'
from research_sibling_raw import REPORT as RAW
RAW_HASH='29c9e9653e10da59aa8cf50a4adc73978cf1d83d7d728b24b4188d8b40b6eb50'
from research_sibling_volume import REPORT as VOL
VOL_HASH='5114063582043cf0a977672cc9169b6219e2d12ac678ea84b87751c4df596880'
from research_sibling_compare import REPORT as COMP
COMP_HASH='feaaddb75aaebe921ef2dff26128f29fcd7fc6a316e9fa2773ee4d01ddc3969c'
from research_pair_cnms import REPORT as PC,EXTRA
from research_pair_labels import REPORT as PL
from research_unit_reports import available,CNMS,HEAD,URL
from collections import defaultdict
DEST=OUT/'双编号独立报送与成交核验'
REPORT=DEST/'原始行与报送复核.json'
POLICY=dict(BASE,目标='独立识别旧开盘同时与组合单位吻合且落在普通股日内范围之外的冲突，反查实际端点和报送。',
 范围='全部可取独立日线，所有双价键、同日对照、弱匹配及零量转正，旧独立标签覆盖逐键对照。',
 输入='原始日线、两版ZIP位置、旧标签、分离区间与CNMS冻结日报。分母不因缺独立报送改变。',
 判断规则='先按原始行重建，排除复权不明、缺量、键错。只把开盘在对侧且越出自身日范围、同供应商两端四价重合的记录列为重点冲突。其余同价单列。',
 核验依据='Kibot两个代码行、供应商两版OHLC和两个永久编号、汇总报送、独立交易日反查。',
 容差='精确十进制，报送总量仅作提示，不等同全市场成交，不推算开盘。未捕获与未报送分开。',
 业务边界='E仅作用于待决开盘来源冲突。冲突不能确定正确替代价。正常对照不授予通过，标签与特征隔离。',
 输出='全量双价独立核查、报送行、旧端点冲突与原冲突清单差集。无数值覆盖。',
 独立验收='原件按文件物理行核验并逆算观察日期，每个端点与旧冻结清单对照，原先未命中及原控制组均保留。')
def init(db):
    pins={};q=db.execute
    sources(db,pins,[(COMP,COMP_HASH,[('双开盘分层','c0'),('旧输入对照','e0'),('风险并集','q0')]),
       (SIB,DIGEST,[('双编号行情','b')]),(RAW,RAW_HASH,[('双版位置','r0')]),
       (PC,'a2733e8817dfef6bd34f6d7fbe6169629c57284f1d1925f486821bb82b4fa625',[('报送对照','cn')]),
       (PL,'e89eea4cbc6407c301f76d1c1ae3838c497507a2c74e0d51a49835278b0ef8ad',[('逐日标签位置','loc')]),
       (POST,'8bd1850a3292122dbe7eede9e7cd54f2bdf1309265c380c9ffac251f1fb4f0f6',[('独立日线','kb')]),
       (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab')])])
    def pin(p,h):
        pins[str(p)]=sha(p);check(pins[str(p)]==h,p.name);return p
    ref=read(POST)['source']
    index=defaultdict(dict);bars={}
    for sym,dt,n,o,h,l,c,v in q("select * from kb").fetchall():
        check(n not in index[sym],'编号重复');index[sym][n]=(dt,o,h,l,c,v)
    for sym,needed in index.items():
        p=BRANCH/'raw/kibot/raw'/(sym+'.csv')
        with pin(p,ref[str(p)]).open() as f:
            for n,row in enumerate(csv.reader(f),1):
                if n not in needed:continue
                d,*values=needed.pop(n)
                check(row==[d[5:7]+'/'+d[8:]+'/'+d[:4],*values],'原日线')
                bars[sym,d]=tuple(map(Decimal,values))
        check(not needed,'日线行号')
    def valid(x):
        o,h,l,c,v=x
        return v>0 and 0<l<=min(c,o) and max(c,o)<=h
    checks=[];risks=set()
    for i,d,s,u,op,scale,v,identity,bar,expected in q("""select id,dt,share0,unit0,op,cl=rawc,old_volume,early_change,
       class0,priority0 from c0 where sr is not null and ur is not null""").fetchall():
        a=bars[s,d];b=bars[u,d]
        comparable=bool(scale and v and v>0 and not identity and valid(a) and valid(b))
        other=bool(comparable and op==b[0] and op!=a[0])
        outside=bool(other and not a[2]<=op<=a[1])
        risk=outside and bar in ('OHLC','OHLCV')
        check(risk==(expected=='CONFLICT') and other==(expected in ('CONFLICT','MATCH_ONLY')),'独立比较')
        checks.append([i,d,comparable,other,outside,risk])
        if risk:risks.add((i,d))
    check(len(checks)==8866 and len(risks)==56,'双价')
    q("create temp table independent as select unnest(?) id,unnest(?) dt,unnest(?) comparable,unnest(?) other0,unnest(?) outside0,unnest(?) risk",[list(x) for x in zip(*checks)])
    with gzip.open(pin(CAL,ref[str(CAL)]),'rt') as f:ds=[x['session_date'] for x in csv.DictReader(f)]
    before={d:(ds[j-2],ds[j-22]) for j,d in enumerate(ds) if j>=22}
    rev=[(i,d,*before[d]) for i,d in sorted(risks)]
    q('create temp table back0 as select unnest(?) id,unnest(?) dt,unnest(?) d1,unnest(?) d2',[list(x) for x in zip(*rev)])
    targets=defaultdict(set)
    for d,s,u in q("""select dt,share0,unit0 from c0 where (dt in (select dt from back0) and priority0='CONTROL')
         or priority0 in ('CONFLICT','MATCH_ONLY') or vintage='RAW_CHANGE'""").fetchall():targets[d].update([s,u])
    cache=set(available())|set(EXTRA);docs=[];tape=[]
    for d,keys in sorted(targets.items()):
        if d not in cache:continue
        day=d.replace('-','');p=CNMS/('CNMSshvol'+day+'.txt');meta=p.with_suffix('.json');info=read(pin(meta,sha(meta)))
        check(info['url']==URL+p.name and info['path']==str(p) and info['sha256']==EXTRA.get(d,info['sha256']),'日报来源')
        lines=pin(p,info['sha256']).read_bytes().splitlines()
        check(lines[0]==('|'.join(HEAD)).encode() and lines[-1]==str(len(lines)-2).encode(),'头尾')
        seen=set()
        for n,line in enumerate(lines[1:-1],2):
            date0,s,x,y,v,m=line.decode().split('|')
            check(date0==day and s and s not in seen and m and m!='O','报送键');seen.add(s)
            if s in keys:
                check(all(Decimal(a).is_finite() and Decimal(a)>=0 for a in [x,y,v]),'量')
                tape.append((d,s,n,v,m))
        docs.append((d,str(p),info['sha256'],len(seen)))
    q('create temp table tape as select unnest(?) dt,unnest(?) sym,unnest(?) line0,unnest(?) amt,unnest(?) mkt',[list(a) for a in zip(*tape)])
    q('create temp table files0 as select unnest(?) dt,unnest(?) path0,unnest(?) digest,unnest(?) n',[list(a) for a in zip(*docs)])
    return pins
def assess(db):
    q=db.execute;facts=lambda s:[list(x) for x in q(s).fetchall()]
    q("""create temp table verified as select a.id,a.dt,a.share0,a.unit0,a.uid,a.event_line,a.bar_no,a.op,a.so,a.ro,a.sh,a.sl,
        a.sr,a.ur,a.class0,a.priority0,a.separated,a.unit_bar,a.old_line,a.new_line,u.old_line old_unit,u.new_line new_unit,
        a.prior_o=u.prior_o old_same_open, a.rawc=a.uraw current_same_close,a.v,a.uv,a.sv,a.rv,
        f.dt is not null captured,x.line0 share_report,y.line0 unit_report,x.amt share_amount,y.amt unit_amount,
        coalesce(x.amt::decimal(38,10)>0,false) has_share,coalesce(y.amt::decimal(38,10)>0,false) has_unit,
        p.id is not null prior_check,if(a.priority0='CONFLICT','E','P') review_state,false eligible
        from c0 a left join files0 f using(dt)
        left join tape x on a.dt=x.dt and x.sym=a.share0 left join tape y on a.dt=y.dt and y.sym=a.unit0
        left join r0 u on u.ev=a.event_line and a.dt=u.dt and u.unit0
        left join cn p on p.id=a.id and p.dt=a.dt
        where (a.dt in (select dt from back0) and a.priority0='CONTROL') or a.priority0 in ('CONFLICT','MATCH_ONLY') or a.vintage='RAW_CHANGE'""")
    check(facts("""select count(*)=count(distinct(id,dt)),countif(priority0='CONFLICT' and not captured) from verified""")==[[True,0]],'日报覆盖')
    check(not q("""select 1 from verified v join cn a using(id,dt)
       where a.sym<>v.share0 or a.peer_sym<>v.unit0 or (a.own_line,a.other_line) is distinct from (v.share_report,v.unit_report) limit 1""").fetchall(),'旧报送')
    q("""create temp table issue as select z.id,z.d,z.monthly,z.dt,z.role0,z.initial0,z.old_hit,
       z.priority0,v.has_share,v.has_unit,v.share_report,v.unit_report,v.class0,v.old_same_open,v.separated,v.unit_bar,
       l.priority previous_priority,v.review_state,false eligible
       from e0 z join verified v using(id,dt) left join loc l using(id,d,monthly,dt) where z.open0='UNIT'""")
    check(not q("""with t as (select a.id,a.d,a.monthly,b.dt,if(a.d=b.d1,'ENTRY','EXIT') role0
         from back0 b join lab a on a.id=b.id and (a.d=b.d1 or (a.monthly and a.d=b.d2))),
        v as (select id,d,monthly,dt,role0 from issue where review_state='E')
        (from t except all from v) union all (from v except all from t) limit 1""").fetchall(),'日期反向重验')
    check(facts("""select count(*),countif(review_state='E'),countif(previous_priority),countif(eligible) from issue""")==[[28,26,21,0]],'影响')
    return dict(totals=facts('select count(*),countif(comparable),countif(other0),countif(risk) from independent'),
        archive=facts('select count(*),sum(n) from files0'),classes=facts("""select priority0,count(*),countif(captured),
            countif(has_share),countif(has_unit),countif(has_unit and has_share) from verified group by 1 order by 1"""),
        original=facts("""select review_state,count(*),count(distinct(id,dt)),countif(monthly),countif(has_share),
           countif(has_unit and has_share),countif(old_same_open),countif(separated),countif(previous_priority) from issue group by all order by 1"""))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[("报送清单","files0","dt"),("双价复核","independent","id,dt"),("交叉证据","verified","id,dt"),("实际范围","issue","id,d,monthly,dt")])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
