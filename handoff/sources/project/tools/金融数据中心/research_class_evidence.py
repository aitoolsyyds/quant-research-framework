"""Bind class observations to exact SEC cover rows or check both symbols through a split."""
import re,csv
from review_amounts import clean
from kibot_reference import LEDGER,BRANCH,inventory
from research_class_covers import SCOPE,REPORT as ARCHIVE,RAW
from research_class_events import REPORT as EVENTS
from research_unit_chain import REPORT as CHAIN
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'证券类别交叉对照'
REPORT=DEST/'两用途申报与行情.json'
POLICY=dict(BASE,目标='对资格日命中核对发行人申报封面，对只有报价命中核对拆分前两种代码的未调收盘和量。合并回原验证范围，不计算因子。',
 判断规则='仅用发行人同一表格行且三格分别是证券名称、准确代码和Nasdaq。分开已受理与滞后，单独定位对应日期，不外推整段。行情只按未调价和成交量同时十进制相等且有成交、无同日另一方匹配列示支持。',
 输入='已归档申报和受理索引、旧试算行号、证券区间和D007分离映射、已有Kibot未调行情。无外部请求。',
 业务边界='封面不补历史到达时间，同一符号不能证明连续性，不能据供应商的分离记录自动改写。保留缺失、同价与反证。',
 输出='逐区间封面证据位置、逐日两侧比对、每个用途观察对应的风险类型及价格版本差异。',
 独立验收='分母与前序一致，独立解析证券行与金额。取成交变化、正常对照和无证据案例重读。',
 完成条件='所有旧有数值的风险观察均有回查路径，仍无正式资格。')
PINS={SCOPE:'138a797a617537c2b16bc13fe62e61f1441a1d212721dff078d0edd290cee5ff',
 ARCHIVE:'168b0c802ca64c9c19f895d6fe4b4c9ea4f868dd7016b8933b87e33622ce7309',
 PRICES:'987930e6c110863fa0762708c7934544478912fadf66dce731b6b37975e9780f',
 EVENTS:'fdaedd20e8bb16680e1527079537cf3fc5a70ced188e384923e8e88c20a2009e',
 WINDOW:'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',
 CHAIN:'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75'}
def bind(db):
    pins={str(p):h for p,h in PINS.items()}
    check(all(sha(p)==h for p,h in PINS.items()),'上游')
    pins.update(read(ARCHIVE)['source'])
    old=Path(read(Path(read(O.parent/'因子历史库/规划与交接/2015-2025/公共输入候选索引.json')['price']['path']))['source']['path'])
    pins[str(old)]=read(PRICES)['source'][str(old)]
    for doc,t,name in [(PRICES,'pts','价格端点'),(PRICES,'obs','观察差异'),(WINDOW,'seg','证据区间'),
          (EVENTS,'diff','变化分组'),(CHAIN,'moves','迁移线索')]:
        path=doc.parent/(name+'.parquet');pins[str(path)]=read(doc)['files'][path.name]
        db.read_parquet(str(path)).create_view(t)
    check(all(sha(Path(p))==h for p,h in pins.items()),'归档')
    return pins,old
def read_rows(html):
    for j,line in enumerate(re.findall(r'(?is)<tr\b[^>]*>(.*?)</tr\s*>',html[:400000]),1):
        cells=[clean(v) for v in re.findall(r'(?is)<t[dh]\b[^>]*>(.*?)</t[dh]\s*>',line) if clean(v)]
        if len(cells)==3 and re.search(r'(?i)\bnasdaq\b',cells[2]):yield j,cells
def covers(db):
    scope=read(SCOPE);out=[]
    for r in scope['cases']:
        k=r['primary'];kind='NO_DOCUMENT';ix=day=accepted=None
        if k:
            day,_,_,rel,accepted=scope['documents'][k]
            check(rel==k and int(k.split('/')[0])==int(r['cik']) and r['lo']<=day<r['hi'],'映射')
            matches=[(i,c[0]) for i,c in read_rows((RAW/k).read_text(errors='replace')) if c[1]==r['sym']]
            kind='UNRESOLVED'
            if len(matches)==1:
                ix,title=matches[0]
                if re.match(r'(?i)^units?\b',title):kind='UNIT'
                elif re.match(r'(?i)^American Depositary Shares?\b',title):kind='ADS'
                elif 'Tangible Equity Units' in title:kind='EQUITY_UNIT'
        out.append((r['id'],r['sym'],r['lo'],r['hi'],r['cik'],k,ix,kind,day,accepted,r['n']))
    db.execute("""create temp table proof as select unnest(?) id,unnest(?) sym,unnest(?) lo,unnest(?) hi,
       unnest(?) cik,unnest(?) document,unnest(?) row_no,unnest(?) class_hint,unnest(?) filed,unnest(?) accepted,
       unnest(?) n,false eligible""",[list(x) for x in zip(*out)])
def tapes(db,pins,old):
    q=db.execute
    q("""create temp table keys0 as select distinct p.id,p.dt,p.sym,p.pos,p.bucket_sym,s.boundary,m.new_sym,m.source_line
        from pts p join seg s using(id,sym,lo,hi) join moves m on m.id=p.id and m.d=s.boundary and m.prior_sym=p.sym
        where not p.admission and p.old_state='VALID' and s.side0='BEFORE' and s.status='DOCUMENTED'""")
    check(q('select count(*),count(distinct(id,dt)) from keys0').fetchall()==[(8798,8798)],'位置')
    q("""create temp table keys1 as select k.*,o.closeunadj orig,o.volume vol from keys0 k
       join read_parquet(?,file_row_number=true) o on k.pos=o.file_row_number and k.bucket_sym=o.ticker and k.dt=o.date""",[str(old)])
    pins[str(LEDGER.resolve())]='06ee711db31fe0a994f56f97667ec43d742f1f45dbbcc95875a9566c0ce86f2a'
    check(sha(LEDGER)==pins[str(LEDGER.resolve())],'独立行情')
    inv=inventory()['raw'];days={};out=[]
    for sym,dt in q("select sym,dt from keys0 union select new_sym,dt from keys0").fetchall():days.setdefault(sym,set()).add(dt)
    for sym,want in sorted(days.items()):
        if sym not in inv:continue
        path=(BRANCH/'raw/kibot/raw'/(sym+'.csv')).resolve()
        check(sha(path)==inv[sym]['sha256'],'对照');pins[str(path)]=inv[sym]['sha256']
        with path.open() as f:
            for j,(d,op,h,l,c,v) in enumerate(csv.reader(f),1):
                dt=d[6:]+'-'+d[:2]+'-'+d[3:5]
                if dt in want:out.append((sym,dt,j,c,v))
    q('create temp table ref as select unnest(?) sym,unnest(?) dt,unnest(?) line,unnest(?) px,unnest(?) vol',[list(x) for x in zip(*out)])
    q("""create temp table tape as with pairs as (select k.*,u.line unit_line,u.px unit_px,u.vol unit_vol,
          a.line share_line,a.px share_px,a.vol share_vol,
          k.orig::decimal(32,14)=u.px::decimal(32,14) and k.vol::decimal(32,8)=u.vol::decimal(32,8) um,
          k.orig::decimal(32,14)=a.px::decimal(32,14) and k.vol::decimal(32,8)=a.vol::decimal(32,8) sm
       from keys1 k left join ref u using(sym,dt) left join ref a on k.new_sym=a.sym and k.dt=a.dt)
       select *,case when vol::double<=0 or orig::double<=0 then 'NO_PRINT'
        when um and sm then 'BOTH' when um then 'UNIT_MATCH' when sm then 'SHARE_MATCH'
        when unit_line is null and share_line is null then 'NO_REF' else 'OTHER' end match_type,false eligible from pairs""")
    check(q('select count(*),count(distinct(id,dt)) from tape').fetchall()==[(8798,8798)],'原行')
def assess(db):
    q=db.execute
    q("""create temp table summary as with signals as (
      select p.id,p.d,p.purpose,countif(t.match_type='UNIT_MATCH') unit_hits,
        countif(t.match_type='SHARE_MATCH') share_hits,countif(t.match_type='BOTH') ambiguous,
        countif(t.match_type='UNIT_MATCH' and t.share_line is not null) distinct_side,
        count(t.id) tested from pts p left join tape t on p.id=t.id and p.dt=t.dt and p.sym=t.sym
        where p.old_state='VALID' and not p.admission group by 1,2,3)
      select o.id,o.d,o.purpose,o.asof_day,o.cutoff_utc,o.admission,o.flags,o.delta_flags,d.reason,
       c.lo,c.sym,c.class_hint,c.filed,c.accepted,c.document,c.row_no,
       s.unit_hits,s.share_hits,s.ambiguous,s.distinct_side,s.tested,
       case when o.admission and c.class_hint in ('ADS','EQUITY_UNIT','UNIT') then
          case when c.accepted::timestamptz>=o.cutoff_utc::timestamptz then 'LATER_COVER'
              when c.filed=o.asof_day then 'ON_FILE_DAY' else 'PRIOR_COVER' end
         when o.admission then c.class_hint when s.unit_hits>0 and s.share_hits>0 then 'MIXED'
         when s.unit_hits>0 then 'UNIT_SUPPORT' when s.share_hits>0 then 'SHARE_SUPPORT'
         else 'UNRESOLVED' end finding,false eligible
       from obs o left join proof c on o.admission and c.id=o.id and c.lo<=o.asof_day and o.asof_day<c.hi
       left join signals s on s.id=o.id and s.d=o.d and s.purpose=o.purpose
       left join diff d on d.id=o.id and d.d=o.d and d.purpose=o.purpose where o.old_state='VALID'""")
    check(q("""select count(*),count(distinct(id,d,purpose)),countif(admission),countif(finding is null),
        countif(reason is not null) from summary""").fetchall()==[(45259,45259,35638,0,35)],'分母')
    return dict(covers=[list(x) for x in q('select class_hint,count(*),sum(n) from proof group by 1 order by 1').fetchall()],
        tape=[list(x) for x in q('select match_type,count(*) from tape group by 1 order by 1').fetchall()],
        findings=[list(x) for x in q('select admission,finding,count(*),count(distinct id) from summary group by 1,2 order by 1,2').fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins,old=bind(db);covers(db);tapes(db,pins,old);stats=assess(db)
        files=persist(db,Path(tmp),[('原件证据','proof','id,lo'),('分离前行情','tape','id,dt'),('用途股类风险','summary','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
