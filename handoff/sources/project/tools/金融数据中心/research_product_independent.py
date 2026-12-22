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
from research_product_patch import REPORT as PATCH,EVID,PRODUCT,UNION,END,FIX,sources,CAL,SRC,csv,gzip
from sec_unit_label_dates import LABEL
from bisect import bisect_left,bisect_right
from collections import defaultdict
DEST=OUT/'非普通股范围独立回读'
REPORT=DEST/'资格交集和观察窗口.json'
POLICY=dict(BASE,目标='独立从申报和季度原行位置重建有效调查时段，验证资格更正及其历史标签影响。',
 范围='十四个同号代码时段、全交易日、月末、四种原候选键共528批、历史标签窗口及前次两类复验并集。',
 输入='证券原件、申报上下文、季度定宽证据、交易日历、原候选键、旧输出和冻结标签日期。',
 判断规则='独立用日期集合求交及穷举每个日月键，检查缺整行和误计。仅在同一区间有前后支持且无相反证据时核对更正，标明当日直接与前后夹证差别。',
 输出='日历应有键、原用途键双向验证、按窗口定位的新增标签范围、可回退标签复验并集。',
 业务边界='仅作事后核证，未来证据不进入预测输入。无到达时间时不得作为历史可用资格，不用成交量替代证券身份。',
 独立验收='与全部原时钟、月频和日频键反查，复验集合及旧覆盖。前后精确边界、零成交和旧清单交集分别计数。')
def init(db):
    pins={}
    sources(db,pins,[(PATCH,'89545bd60d0c6954d5e2132a7e3e2d494e8e474ac250e2e6018ebef2420f4d1b',
        [('分段更正','patch'),('资格调整并集','adj'),('实际用途','usage0'),('复验并集','queue0')]),
      (PRODUCT,'b6275f8a39eec1c8cac237b449f5716a52402735f1dc8c6d7851730eeb1363b3',[('季度类别','qt'),('证据区间','g')]),
      (EVID,'4d432a84bdeb6dddca3b61592a38490b33e0eeccfd15c47a24a31d1c86387604',[('上下文核证','proof0')]),
      (UNION,'51081f852666c597d6e4354f897abee6b05053a19f336a21dd3260d8cc35c5fd',[('股类标签复验','labels0')]),
      (END,'e273b082a43e4039310febf5bb85eae0c8772bdd0d4550f18f32d4b94f16c06f',[('复验并集','priorq')]),
      (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',[('资格调整并集','prioradj')]),
      (LABEL,'c08e8865ee39c181d0e6932ec437c19bd6995a680b564276f5e64786a81a0107',[('端点核查','lab')])])
    for p in [CAL,SRC/'范围.json']:
        pins[str(p)]=sha(p);check(pins[str(p)]==read(PATCH)['source'][str(p)],'原轴')
    with gzip.open(CAL,'rt') as fd:ds=[r['session_date'] for r in csv.DictReader(fd)]
    check(ds==sorted(set(ds)),'日历')
    q=db.execute
    q("""create temp table calendar as select unnest(?) dt,unnest(?) next0""",[ds[:-1],ds[1:]])
    names=defaultdict(list);keys=read(SRC/'范围.json')['files']
    for item in keys.values():
        k=item['scope']['path'];pins[k]=sha(Path(k))
        check(pins[k]==item['scope']['sha256'],'批次')
        names[item['lane']].append(k)
    for lane,ls in names.items():
        check(len(set(ls))==len(ls)==132,'月数');db.read_parquet(sorted(ls),hive_partitioning=False).create_view(lane)
    check(len(keys)==528 and len(names)==4,'文件数')
    # Reconstruct without using the proposed dates or eligibility flags.
    expected=[]
    for i,s,l,h in q("select id,sym,lo,hi from g order by id,lo").fetchall():
        rows=q("""select dt,code0,market0,company,cik,id_state,inconsistent,independent_role
          from proof0 where id=? and sym=? and lo=? and hi=?""",[i,s,l,h]).fetchall()
        kinds={v[-1] for v in rows}
        if len(kinds)!=1 or not kinds<={'ADS','UNIT'} or not all(v[1]==s and v[2]=='NASDAQ' and v[3]==v[4] and v[5]=='MATCH' and not v[6] for v in rows):continue
        role,=kinds
        a=sorted(set(v[0] for v in rows))
        raw=q("""select quarter_end,title from qt where id=? and quarter_end>=? and quarter_end<? and codes=1
           and owners=1 and not review and not removed and line_no is not null""",[i,l,h]).fetchall()
        b=sorted(set(d for d,t in raw if (re.search(r'\b(ADS|ADR)\b',t) if role=='ADS' else re.search(r'\b(UT|UNIT|UNITS)\b',t))))
        if min(len(a),len(b))<2:continue
        low=max(a[0],b[0]);high=min(a[-1],b[-1])
        check(set(d for d,t in raw if low<=d<=high)<=set(b),'季度矛盾')
        for j in range(bisect_left(ds,low),bisect_right(ds,high)):
            today=ds[j];future=ds[j+1];days=[(ds[j-1],False)]
            if today[:7]!=future[:7]:days.append((today,True))
            for d,m in days:
                expected.append((i,s,d,m,today,future,role,a[bisect_right(a,today)-1],a[bisect_left(a,today)],b[bisect_right(b,today)-1],b[bisect_left(b,today)]))
    q("""create temp table rebuilt(id int,sym varchar,d varchar,monthly boolean,asof_day varchar,next_session varchar,role0 varchar,
        prev_form varchar,next_form varchar,prev_q varchar,next_q varchar)""")
    q('insert into rebuilt select '+','.join(['unnest(?)']*11),[list(z) for z in zip(*expected)])
    return pins
def assess(db):
    q=db.execute
    facts=lambda sql:[list(r) for r in q(sql).fetchall()]
    def same(a,b):
        check(facts('select count(*) from (('+a+' except all '+b+') union all ('+b+' except all '+a+'))')==[[0]],a[:60])
    same('from rebuilt','select '+','.join(db.table('rebuilt').columns)+' from patch')
    same('from priorq',"from queue0 where stage0<>'PRODUCT_DUAL'")
    same('from prioradj',"from adj where restriction is distinct from 'PRODUCT_PROOF_ONLY'")
    same("select id,if(monthly,'month','day'),d,asof_day,next_session from rebuilt",
         "select id,clock,observation,decision,next_session from adj where restriction='PRODUCT_PROOF_ONLY' and not use_allowed")
    scope=[]
    for t,pur,m in [('price188','ROC10',False),('price77','NATR14',False),('month56','MOM12_1',True),('fiscal','GP_AT',True)]:
        axis="left(t.cutoff_utc,10)" if m else "left(t.qualification_asof_model,10)"
        proof='false' if m else 't.strict_known_at_proven'
        scope.append(f"""select b.id,b.sym,b.d,b.monthly,b.asof_day,t.cutoff_utc,t.source_id,t.component,t.formula_version,'{pur}' purpose,
         {proof} time_confirmed,false eligible from {t} t join rebuilt b on t.security_id='SHARADAR:'||b.id
         and t.observation_date=b.d and b.monthly={m} and {axis}=b.asof_day""")
    q('create temp table frozen as '+' union all '.join(scope))
    same('select id,d,monthly,asof_day,cutoff_utc,purpose from frozen',
         "select id,d,monthly,asof_day,cutoff_utc,purpose from usage0 where route0='CORRECTION_LAYER'")
    same('select id,d,asof_day,purpose from frozen',"select id,d,asof_day,purpose from queue0 where stage0='PRODUCT_DUAL'")
    check(facts("select count(*),countif(time_confirmed or eligible),count(distinct(id,d,purpose)) from frozen")==[[24802,0,24802]],'原范围')
    q("""create temp table touches as with bounds as (select id,sym,min(asof_day) first0,max(asof_day) last0 from rebuilt group by all),
       labeled as (select l.*,if(l.monthly,l.d,c.next0) asof_day from lab l join calendar c on l.d=c.dt where id in (select id from bounds))
       select l.id,l.d,l.monthly,l.asof_day,l.entry,l.exit_day,l.enter_state,l.exit_state,b.sym,b.first0,b.last0,
        l.asof_day between first0 and last0 admission,l.entry between first0 and last0 entry_hit,
        l.exit_day between first0 and last0 exit_hit,
        o.id is not null already,false eligible from labeled l join bounds b on b.id=l.id
         and b.first0<=coalesce(l.exit_day,l.entry) and b.last0>=l.asof_day
        left join labels0 o on o.id=l.id and o.d=l.d and o.monthly=l.monthly""")
    same('select id,sym,d,monthly,asof_day from rebuilt','select id,sym,d,monthly,asof_day from touches where admission')
    q("""create temp table union0 as select id,d,monthly,asof_day,entry,exit_day,enter_state,exit_state,
        true previous0,false eligible from labels0 union all select distinct id,d,monthly,asof_day,entry,exit_day,enter_state,exit_state,
        false,false from touches where not already""")
    check(facts('select count(*)=count(distinct(id,d,monthly)),countif(eligible),countif(previous0) from union0')==[[True,0,46237]],'收益复验')
    return dict(dates=facts("""select role0,count(*),countif(prev_form=next_form),countif(prev_q=next_q),
        countif(prev_form<>next_form and prev_q<>next_q),countif(prev_form=next_form and prev_q=next_q) from rebuilt group by 1 order by 1"""),
       labels=facts("""select monthly,count(distinct(id,d,monthly)),countif(admission),countif(entry_hit),countif(exit_hit),
          countif(not admission),countif(already) from touches group by 1 order by 1"""),
       union_count=facts("select count(*),countif(not previous0) from union0"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('应有日期','rebuilt','id,d,monthly'),('实际范围','frozen','id,d,purpose'),('股类观察关联','touches','id,d,monthly,sym'),('股类标签复验','union0','id,d,monthly')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
