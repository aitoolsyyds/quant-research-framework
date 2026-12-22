"""Rebuild selected dual-tape cases and ordinary controls from raw CSVs. Locate old inputs, never recompute signals."""
from bisect import bisect_left
from datetime import datetime
from decimal import Decimal
from zipfile import ZipFile
from research_class_dual import REPORT as DUAL,BRANCH,CAL
from research_unit_windows import SRC
from governance import SNAP
import csv,gzip
from research_class_prices import (M,V,guard,check,read,sha,external_output_lock,Path,WORK,PLAN,RULE,save_new,connect,
    VERSION,TemporaryDirectory,persist,REPORT as PRICES,WINDOW,STOCKS,MASTER,O,POLICY as BASE)
SCRIPT=Path(__file__)
OUT=WORK/'V2.2研究输入范围'/sha(SCRIPT)[:16]
DEST=OUT/'并存行情复验'
REPORT=DEST/'双侧原件及观察反查.json'
POLICY=dict(BASE,目标='按D003原始行和独立来源两个代码复核同日异常与正常对照，反查原试算引用范围。',
 范围='所有同日独立双侧报价中的同量同价提示、普通股与组合证券价量吻合、仅价格吻合，以及全部普通股量价吻合对照。资格和价格分开，不推断全部未知行。',
 输入='原压缩档案、交易日、D007配对、独立源真实行号、冻结旧观察序列。观察范围覆盖配对主标的及对方。',
 判断规则='用交易日切片对账每个事件。独立按行复原量价。两来源出现相同收盘不代表相同成交。保留价同量异、未解释和正常对照。逐用途按旧观察端点反查。',
 业务边界='仅追踪候选风险，不证明所有历史身份正确，不重算、不写正式状态。未出现于旧观察的日期仍保留。',
 输出='逐事件范围、源行位置、控制分层及潜在受影响观察。与前序风险时段分别计数。',
 独立验收='复读源文件时间、代码及原始位置，核不同证券同一天有交易与真实窗口的交集。覆盖零命中、误配及无种子反例。',
 完成条件='所有选定位置与对照可回查，新旧范围和状态保留且无正式使用。')
def sources(db):
    pins={str(DUAL):'150e1afe53055a3a9a5e668e2f0c13d49d5b88c199f21d74cb7bef847780e7ee',
      str(PRICES):'987930e6c110863fa0762708c7934544478912fadf66dce731b6b37975e9780f',
      str(SNAP):'de4ea90636cb1d3717c1cb3974b8baf37c04bae82b46068d0abab7baa93558df'}
    check(all(sha(Path(k))==h for k,h in pins.items()),'报告')
    pins[read(SNAP)['stocks']['path']]='9db688e2fea11b434d85dfc001833dd5034c11b2fb0c59e0d863ebe8b1ab3a36'
    pins[str(CAL)]=read(DUAL)['source'][str(CAL)]
    pins[str(WINDOW)]=read(PRICES)['source'][str(WINDOW)]
    for f,n,t in [(DUAL,'并存行情','days'),(DUAL,'配对范围','pairs'),(WINDOW,'用途影响','imp')]:
        path=f.parent/(n+'.parquet');pins[str(path)]=read(f)['files'][path.name]
        db.read_parquet(str(path)).create_view(t)
    check(all(sha(Path(k))==h for k,h in pins.items()),'来源')
    return pins
def review(db,pins):
    q=db.execute
    with gzip.open(CAL,'rt') as f:sessions=[r['session_date'] for r in csv.DictReader(f) if '2014'<=r['session_date'][:4]<='2025']
    observed=dict(q('select source_line,list(dt order by dt) from days group by 1').fetchall())
    for key,a,b in q('select source_line,d,other_end from pairs').fetchall():
        check(observed.pop(key,[])==sessions[bisect_left(sessions,a):bisect_left(sessions,b)],'应有日期')
    check(not observed,'多余日期')
    q("""create temp table selected as select a.*,p.ticker,p.unit_ticker,case when outcome='OTHER_DUAL' then 'UNIT_PRICE_ONLY'
       else outcome end reason from days a join pairs p using(source_line)
       where outcome in ('UNIT_MATCH','DUPLICATE_WITH_DUAL','SHARE_MATCH') or outcome='OTHER_DUAL' and px=kx""")
    wanted={};compare={};inputs=[]
    for key,dt,t,u,s,k,sl,kl,x,v,ux,uv,sx,sv,kx,kv,kind in q("""select source_line,dt,ticker,unit_ticker,hist,prior_sym,sl,kl,
       px,vol,ux,uv,sx,sv,kx,kv,reason from selected""").fetchall():
        for j,sym,px,n in [(1,t,x,v),(2,u,ux,uv)]:
            wanted.setdefault(sym.encode(),{}).setdefault(dt.encode(),[]).append((key,j,px,n))
        for sym,line,px,n in [(s,sl,sx,sv),(k,kl,kx,kv)]:
            compare.setdefault(sym,{}).setdefault(line,[]).append((dt,px,n))
        check(sx!=kx and min(sv,kv,x,v,ux,uv)>0,'对照')
        expected='SHARE_MATCH' if (x,v)==(sx,sv) else 'UNIT_MATCH' if (x,v)==(kx,kv) else 'DUPLICATE_WITH_DUAL' if (x,v)==(ux,uv) else 'UNIT_PRICE_ONLY'
        check(kind==expected and (kind!='UNIT_PRICE_ONLY' or x==kx),'分类')
    for sym,lines in compare.items():
        p=(BRANCH/'raw/kibot/raw'/(sym+'.csv')).resolve()
        pins[str(p)]=read(DUAL)['source'][str(p)]
        check(sha(p)==pins[str(p)],'参考')
        with p.open() as f:
            for i,row in enumerate(csv.reader(f),1):
                for dt,px,n in lines.pop(i,[]):
                    check(datetime.strptime(row[0],'%m/%d/%Y').date().isoformat()==dt and Decimal(row[4])==px and Decimal(row[5])==n,'独立原件')
        check(not lines,'参考行丢失')
    with ZipFile(read(SNAP)['stocks']['path']) as z,z.open(z.namelist()[0]) as f:
        check(f.readline().strip()==b'ticker,date,open,high,low,close,volume,closeadj,closeunadj,lastupdated','表头')
        for line,r in enumerate(f,2):
            a=r.find(b',');sym=r[:a]
            if sym not in wanted:continue
            dt=r[a+1:a+11]
            if dt not in wanted[sym]:continue
            fields=r.decode().strip().split(',')
            for key,j,px,n in wanted[sym].pop(dt):
                check(fields[1]==dt.decode() and Decimal(fields[8])==px and Decimal(fields[6])==n,'D003量价')
                inputs.append((key,dt.decode(),j,line))
    check(line==45761472 and not any(wanted.values()) and len(inputs)==1224,'行号')
    q('create temp table loc as select unnest(?) source_line,unnest(?) dt,unnest(?) side0,unnest(?) original_line',[list(a) for a in zip(*inputs)])
    q("""create temp table reviewed as select s.*,l.original_line main_line,r.original_line unit_line from selected s
      join loc l using(source_line,dt) join loc r using(source_line,dt) where l.side0=1 and r.side0=2""")
    check(q('select count(*),count(distinct(source_line,dt)) from reviewed').fetchall()==[(612,612)],'双侧')
    q("""create temp table flagged as select source_line,dt,reason,unnest([id,other_id]) id,unnest(['MAIN','UNIT']) side0
        from reviewed where reason<>'SHARE_MATCH'""")
    return sessions
def link(db,pins,sessions):
    q=db.execute
    cfg=SRC/'范围.json';pins[str(cfg)]=read(PRICES)['source'][str(cfg)]
    check(sha(cfg)==pins[str(cfg)],'范围')
    ends=list({d[:7]:d for d in sessions}.values())
    q('create temp table months as select unnest(?) d,unnest(?) ds',[ends[12:],[ends[i-12:i] for i in range(12,len(ends))]])
    q('create temp table sessions as select unnest(?) d,unnest(?) lag10',[sessions[10:],sessions[:-10]])
    for lane in ('price188','month56','price77'):
        paths=[]
        for r in read(cfg)['files'].values():
            if r['lane']!=lane:continue
            p=Path(r['output']['path']);pins[str(p)]=r['output']['sha256'];paths.append(str(p))
            check(sha(p)==pins[str(p)],'旧批次')
        check(len(set(paths))==132,'月份')
        db.read_parquet(paths,hive_partitioning=False).create_view('original',replace=True)
        extra={'price188':',lag_day,current_source_row_id,lag_source_row_id','month56':',source_row_ids','price77':',seed_date'}[lane]
        q(f"""create temp table {lane} as select split_part(security_id,':',2)::int id,observation_date d,cutoff_utc,
          numerical_status old_state{extra} from original where security_id in (select 'SHARADAR:'||id from flagged)""")
    check(not q('select 1 from price188 join sessions using(d) where lag_day is distinct from lag10 limit 1').fetchall(),'滞后')
    q("""create temp table affected as with uses0 as (
         select f.*,t.d,t.cutoff_utc,t.old_state,'ROC10' purpose,if(f.dt=t.d,t.current_source_row_id,t.lag_source_row_id) pos
           from flagged f join price188 t on f.id=t.id and (f.dt=t.d or f.dt=t.lag_day)
         union all select f.*,t.d,t.cutoff_utc,t.old_state,'MOM12_1',list_extract(t.source_row_ids,list_position(t.ds,f.dt))
           from flagged f join (select * from month56 join months using(d)) t on t.id=f.id and list_contains(t.ds,f.dt)
         union all select f.*,t.d,t.cutoff_utc,t.old_state,'NATR14',null
           from flagged f join price77 t on t.id=f.id and t.seed_date<=f.dt and t.d>=f.dt)
       select u.*,i.id is not null previous_scope,false eligible from uses0 u left join imp i using(id,d,purpose)""")
    check(not q("""select 1 from affected where eligible or old_state='VALID' and purpose!='NATR14' and pos is null
        union all select 1 from affected group by source_line,dt,id,purpose,d having count(*)>1 limit 1""").fetchall(),'窗口')
    return dict(controls=[list(r) for r in q("select reason,count(*),count(distinct id) from reviewed group by 1 order by 1").fetchall()],
        cases=[list(r) for r in q("""select purpose,old_state,count(distinct(id,d)),count(distinct(id,d)) filter(where not previous_scope)
        from affected group by 1,2 order by 1,2""").fetchall()])
def run():
    guard(OUT,6<<30);OUT.mkdir(exist_ok=True,parents=True)
    with connect() as db,TemporaryDirectory(dir=OUT) as tmp:
        pins=sources(db);stats=link(db,pins,review(db,pins))
        files=persist(db,Path(tmp),[('同日双侧复验','reviewed','source_line,dt'),('影响反查','affected','id,d,purpose,source_line,dt')])
        doc=dict(plan=sha(PLAN),version=RULE,snapshot=V,manual=VERSION,program=sha(SCRIPT),source=pins,
           policy=POLICY,files=files,stats=stats,eligible=False,applied=0)
        if not DEST.exists():
            save_new(Path(tmp)/REPORT.name,doc);Path(tmp).rename(DEST)
        check(read(REPORT)==doc and all(sha(DEST/k)==h for k,h in files.items()),'回读')
        print(REPORT,sha(REPORT),stats)
if __name__=='__main__':
    with external_output_lock(M/'首批到达核对.lock'):run()
