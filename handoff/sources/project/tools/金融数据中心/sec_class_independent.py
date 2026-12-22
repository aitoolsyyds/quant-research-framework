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
from sec_class_reconcile import REPORT as FIX,LED,B,OLD,CHAIN,CAL,WIN
from research_span import SRC
from research_delivery_check import raw
from research_unit_chain import RAW
from datetime import timedelta
from collections import defaultdict
import csv,gzip
DEST=OUT/'股类逐键验收'
REPORT=DEST/'证券角色与原始用途独立核对.json'
POLICY=dict(BASE,目标='从原批次和有效日期独立复核单位更正的漏项、越界、同代码影响及回退。仅核验历史资格更正层。',
 范围='108段全部原用途和同一编号的其他历史区间、首末日、代码交接日以及混合股类对照。未验证交易、收益和实际到达。',
 输入='528份原始用途键、定宽季度文件、主档编号、日历、上轮资格和用途队列、原始申报。',
 判断规则='从原用途和独立日历重建证据分母。用交易日核对闭开区间，不按证券编号整段排除。复验旧版本恢复、同一代码及同一编号多段隔离，核对首末日及尾部别名。',
 输出='原批次回查、待核用途、窗口传导与边界控制，以及当期冲突提示。所有行均不签发正式使用资格。',
 业务边界='风险清单仍有未复核的跨段价格、退市和后续观察依赖，不能把使用检查当作收益或数据发布。',
 独立验收='独立重建预期分母和变更差集，查同一证券后续价格窗口是否直接或间接引用旧段。')
def init(db):
    pins={}
    def add(p,h):
        check(sha(p)==h,'来源 '+p.name);pins[str(p)]=h
    for f,h,items in [
      (FIX,'8f57a6a4181e21d14ee16c73e2c9f4d64495fe6712f1a112c24724ac83a9c4aa',
        [('范围规则','decisions'),('分段更正','overlay'),('资格调整并集','merged'),('实际依赖','affected'),('复验并集','queue1'),('股类冲突','held'),('受影响横截面','impact'),('同日交接','change0'),('末日事件','terminal')]),
      (LED,'71d005b42d440d7edd2a646fd6995dfa25c624559058097ec86b6f35c53a0e92',
        [('全部区间','spans'),('季度回核','qq'),('末段','edge0'),('前后代码','neighbors'),('子单位缺口','absent'),('交易日','prices')]),
      (OLD,'ed5db427abdbb60b4edfd2ffe2b22ce45781d2b593b594b55db633eb7809105a',[('复验并集','baseq'),('资格调整并集','basea')]),
      (WIN,'d52a9e9d4d11d3440e1f260e34f12edf59117fbd7b05ffa67199295e496d7aed',[('用途影响','use0'),('窗口反查','win')]),
      (CHAIN,'50a5686a43384e22231ae065a7a318b31027d31277bbf90256bf1db86a5edc75',[])]:
        add(f,h)
        for k,v in items:
            p=f.parent/(k+'.parquet');add(p,read(f)['files'][p.name]);db.read_parquet(str(p)).create_view(v)
    for f in [FIX,LED]:
        for k,h in read(f)['source'].items():
            if k.endswith(('tickers.zip','htm','.xml')):add(Path(k),h)
    add(CAL,read(LED)['source'][str(CAL)])
    with gzip.open(CAL,'rt') as f:ds=[(r['session_date'],(datetime.fromisoformat(r['close'])+timedelta(seconds=1)).isoformat()) for r in csv.DictReader(f)]
    check(ds==sorted(set(ds)),'交易日')
    q=db.execute
    q("""create temp table sessions as select d,utc,lead(d) over(order by d) nxt from (select unnest(?) d,unnest(?) utc)""",list(map(list,zip(*ds))))
    f=SRC/'范围.json';add(f,'23f7bb4b5bcc3e7241d5cfa5ed86ce084caf4ffc1c99bb282f17897da5dbbf8e')
    q("create temp table original(id int,d varchar,asof_day varchar,purpose varchar,cutoff_utc varchar,source_id varchar,formula_version varchar)")
    items=read(f)['files']
    check(len(items)==528,'分母')
    for lane,purpose,src,monthly in [('fiscal','GP_AT','JKP153:gp_at',True),('month56','MOM12_1','JKP153:ret_12_1',True),
            ('price77','NATR14','TALIB::NATR',False),('price188','ROC10','TALIB::ROC',False)]:
        paths=[]
        for v in items.values():
            if v['lane']!=lane:continue
            info=v['scope'];p=Path(info['path']);add(p,info['sha256']);paths.append(str(p))
        check(len(set(paths))==132,'月份')
        q("""insert into original select cast(split_part(security_id,':',2) as int),observation_date,
           if(?,observation_date,c.nxt),?,cutoff_utc,source_id,formula_version
           from read_parquet(?,hive_partitioning=false) left join sessions c on observation_date=c.d
           where source_id=? and security_id in (select 'SHARADAR:'||id::varchar from spans union select 'SHARADAR:631099')""",
           [monthly,purpose,paths,src])
    check(not q("""select 1 from original o left join sessions s on s.d=o.asof_day where s.utc is null
       or s.utc is distinct from o.cutoff_utc or (o.purpose in ('GP_AT','MOM12_1') and left(o.d,7)=left(s.nxt,7)) limit 1""").fetchall(),'独立截止')
    source=read(CHAIN)['source']
    codes={int(r['permaticker']):(n,r['cusips'].split()) for n,r in enumerate(raw('tickers'),2) if r['table']=='stocks'}
    checked=set()
    for per, in q("select distinct period from qq where accepted_hint order by 1").fetchall():
        p=RAW/(per+'.txt');add(p,source[str(p)])
        body=p.read_bytes().decode('ascii').splitlines()
        for i,lo,rn,slot,n,kind in q("select id,lo,source_line,slot,line_no,kind from qq where period=? and accepted_hint",[per]).fetchall():
            line=body[n-1]
            check(rn==codes[i][0] and line[:9]==codes[i][1][slot-1] and line[67:70]!='*D*','原始标识')
            if kind=='UNIT':
                check(any(w in ('UNIT','UNITS','UT','UTS') for w in re.findall('[A-Z]+',line[40:67])),'外部季度')
                checked.add((i,lo))
    check(checked==set(q('select id,lo from spans where unit_n>0').fetchall()),'独立季度范围')
    from research_quote_windows import METHODS
    for k,h in METHODS.items():add(SCRIPT.parents[1]/'历史因子批次'/(k+'.py'),h)
    outputs=[]
    for it in items.values():
        r=it['output'];add(Path(r['path']),r['sha256'])
    for lane,purpose,col,extra in [('price188','ROC10','numerical_status',',lag_day'),('price77','NATR14','numerical_status',',seed_date,prefix_sessions'),
                                     ('month56','MOM12_1','numerical_status',''),('fiscal','GP_AT','numerical_state','')]:
        paths=[v['output']['path'] for v in items.values() if v['lane']==lane]
        check(len(set(paths))==132,'批次输出')
        q(f"""create temp table {lane} as select cast(split_part(security_id,':',2) as int) id,observation_date d,
           cutoff_utc,? purpose,{col} old_state{extra} from read_parquet(?,hive_partitioning=false)
           where security_id in (select distinct 'SHARADAR:'||id::varchar from spans union select 'SHARADAR:631099')""",[purpose,paths])
    return pins
def assess(db):
    q=db.execute
    def facts(sql):return [list(v) for v in q(sql).fetchall()]
    def same(a,b):
        for left,right in [(a,b),(b,a)]:
            check(not q(f"({left}) except all ({right}) limit 1").fetchall(),'双向回查 '+left[:52])
    q("""create temp table output0 as select * from price188 union all by name from price77
      union all by name from month56 union all by name from fiscal""")
    same('select id,d,cutoff_utc,purpose from original','select id,d,cutoff_utc,purpose from output0')
    q("""create temp table audit as select o.*,b.old_state,b.lag_day,b.seed_date,b.prefix_sessions,
        s.sym0,s.lo,s.hi,s.share_n,s.route0,case when s.id is null then 'CONTROL'
        when s.route0='PRIOR_QUEUE' then 'PREVIOUS' when s.share_n>0 then 'DISPUTE' else 'NEW' end role0
        from original o join output0 b using(id,d,cutoff_utc,purpose)
        left join spans s on o.id=s.id and o.asof_day between s.lo and (s.hi::date-1)::varchar""")
    check(facts("select count(*),count(distinct(id,d,purpose)),countif(old_state is null) from audit")[0][2]==0,'原数值状态')
    check(not q('select 1 from audit group by id,d,purpose having count(*)<>1 limit 1').fetchall(),'多重命中')
    check(facts("select count(*),count(distinct id),count(distinct(id,lo)) from audit where role0='NEW'")==[[61240,84,97]],'资格影响')
    k='id,d,asof_day,purpose,cutoff_utc'
    same('select '+k+" from audit where role0='NEW'",'select '+k+' from affected')
    same('select '+k+" from audit where role0='DISPUTE'",'select '+k+' from held')
    same("""select distinct id,d,asof_day,cutoff_utc,sym0,lo,hi from audit where role0='NEW'""",
         "select id,d,asof_day,cutoff_utc,sym0,lo,hi from overlay where old_in_scope and not corrected_in_scope and not eligible")
    same("select * from baseq","select * from queue1 where stage0<>'SCOPE_108'")
    same("select id,d,purpose,asof_day from queue1 where stage0='SCOPE_108'","select id,d,purpose,asof_day from audit where role0='NEW'")
    same("select * from basea","select m.* from merged m anti join overlay o on m.id=o.id and m.decision=o.asof_day and m.observation=o.d and m.clock=if(o.monthly,'month','day')")
    check(not q("""select 1 from merged m join audit a on m.id=a.id and m.observation=a.d and m.decision=a.asof_day
       where a.role0='DISPUTE' and m.issue='UNIT_NOT_COMMON' limit 1""").fetchall(),'普通股冲突')
    same("select d,asof_day,count(distinct id) from audit where role0='NEW' group by all","select d,asof_day,affected from impact")
    check(facts('select count(*),countif(on_last_day) from terminal')==[[42,42]],'末日')
    check(facts('select count(*),countif(found or linked) from absent')==[[8,0]],'缺口')
    check(facts("""select count(*),countif(a.role0='CONTROL') from edge0 e join audit a using(id,d,asof_day,cutoff_utc)""")==[[10,10]],'末段')
    check(facts("""select count(*) from neighbors where neighbor='SAME_SYMBOL' and lo<other_hi and other_lo<hi""")==[[0]],'同代码')
    q("""create temp table calendar0 as select d,row_number() over(order by d) n,lead(d) over(order by d) next_session from sessions where d>='2014-01-02'""")
    q("""create temp table month0 as select max(d) d,row_number() over(order by max(d)) n from calendar0 group by left(d,7)""")
    check(not q("""select 1 from audit a join calendar0 c using(d) left join calendar0 b on b.n=c.n-10
      where a.purpose='ROC10' and a.lag_day is distinct from b.d or a.purpose='NATR14' and
        (a.seed_date is distinct from if(a.d>='2018-01-02','2018-01-02','2014-01-02')
          or a.prefix_sessions is distinct from c.n-if(a.d>='2018-01-02',1007,0)) limit 1""").fetchall(),'种子或滞后')
    q("""create temp table previous_inputs as with tails as (
        select a.id,a.d,a.asof_day,a.purpose,a.cutoff_utc,a.role0,a.old_state,s.lo unit_start,s.hi unit_end,s.sym0 source_symbol,
          a.lag_day,a.seed_date from audit a join decisions s on s.id=a.id and s.revise and s.hi<=a.asof_day where a.role0<>'NEW'),
        daily as (select t.*,case when t.purpose='ROC10' then
             ((t.lag_day>=unit_start and t.lag_day<unit_end)::int + (t.d>=unit_start and t.d<unit_end)::int)
             when t.purpose='NATR14' then (select count(*) from calendar0 where d>=greatest(t.seed_date,t.unit_start) and d<=t.d and d<t.unit_end) end exposure
            from tails t where t.purpose in ('NATR14','ROC10')),
        monthly as (select t.*,count(*) exposure from tails t join month0 c on t.d=c.d join month0 b on c.n-b.n between 1 and 12
           where t.purpose='MOM12_1' and b.d>=unit_start and b.d<unit_end group by all)
       select * from (from daily union all from monthly) where exposure>0""")
    q("""create temp table indirect0 as with a as (select id,d,asof_day,purpose,cutoff_utc,role0,old_state,sum(exposure) hits,
       count(*) n_segments from previous_inputs group by all)
       select a.*,v.admission as prior_admission,v.used_days prior_days,u.stage0 prior_stage,
          u.id is null and v.id is null as new_risk,false eligible from a left join use0 v using(id,d,asof_day,purpose,cutoff_utc)
          left join queue1 u using(id,d,asof_day,purpose)""")
    check(not q("""select 1 from indirect0 where role0='NEW' or hits<=0 or purpose='GP_AT' or eligible or
       (purpose='ROC10' and hits>2) or (purpose='MOM12_1' and hits>12) limit 1""").fetchall(),'跨期')
    q("""create temp table folded as select a.*,w.hits as lookback_hits,w.new_risk from audit a left join indirect0 w
       using(id,d,purpose,asof_day,cutoff_utc) where a.role0='NEW' or w.id is not null""")
    q("""create temp table controls as select a.*,e.flag from audit a left join edge0 e using(id,d,asof_day,cutoff_utc)
      where a.role0<>'NEW' and (a.role0='DISPUTE' or e.id is not null or a.id=631099 or exists
        (select 1 from change0 c where a.id=c.companion and a.asof_day=c.boundary))""")
    return dict(roles=facts("select role0,count(*),count(distinct id),countif(old_state='VALID') from audit group by 1 order by 1"),
      indirect=facts("select purpose,count(*),count(distinct id),countif(new_risk),countif(old_state='VALID') from indirect0 group by 1 order by 1"),
      direct=facts("select purpose,count(*),countif(old_state='VALID') from audit where role0='NEW' group by 1 order by 1"),
      controls=facts("select role0,count(*),count(flag) from controls group by 1 order by 1"))
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=init(db);stats=assess(db)
        files=persist(db,Path(tmp),[('全部原始用途','audit','id,d,purpose'),('跨期引用','previous_inputs','id,d,purpose,unit_start'),('跨期复验','indirect0','id,d,purpose'),
           ('直接与跨期','folded','id,d,purpose'),('控制核对','controls','id,d,purpose')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
