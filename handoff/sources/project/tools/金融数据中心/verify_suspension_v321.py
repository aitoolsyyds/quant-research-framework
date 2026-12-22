"""Independent cross-section, observation window and historical UI checks. No outcomes."""
import json,subprocess,csv,statistics
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from center import M,guard,sha,check,write,read,external_output_lock
from trial_v32 import record,task_check,bind,csvfile
from suspension_v321 import REPORT,OUT,DOCS,ID,BASE,CLOCK,LAST as BEFORE,PAGE0
from history_members_v321 import PROOF,CAL
from show_history_boards_v32 import PAGE
from normalize import connect
from terminal_docs_v32 import RAW,verify_doc
SCRIPT=Path(__file__).resolve()
TARGET=OUT/('校验与展示-'+sha(SCRIPT)[:12])
AUDIT=TARGET/'复核.json'
def tab(p):
    with p.open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def validate(db):
    task_check()
    pins={}
    bind(REPORT,'04d31a4c9cdf2b279bf1a53b7a893b1f3b3d384180181fc7971a049f81c6a44e',pins)
    a=read(REPORT)
    for k,h in {**a['files'],**a['pins']}.items():check(sha(OUT/k)==h,k)
    for sym,(rel,h,*_) in DOCS.items():check(verify_doc(rel)['sha256']==h,sym)
    restrictions=tab(OUT/'开盘限制.csv')
    check({(r['代码'],r['预定开盘UTC'][:10],r['原键']) for r in restrictions}=={('FREDQ','2019-10-10','ONE_KEY'),('PRKR','2018-08-17','ONE_KEY'),('RDBX','2022-08-11','ONE_KEY')},'blocked')
    tape=tab(OUT/'报送对照.csv')
    check(len(tape)==len({(r['日期'],r['设施']) for r in tape})==20 and sum(bool(r['原始行']) for r in tape)==9,'matches')
    q=db.execute
    q("set timezone='America/New_York'")
    for name,p in [('r',OUT/'重排全池.parquet'),('source0',BASE/'2019/每日诊断.parquet'),('days',CAL.parent/'观察起止时间.parquet'),
        ('flags',CLOCK.parent/'2019/日期证据.parquet'),('stored',OUT/'受影响观察.parquet')]:
        db.read_parquet(str(p)).create_view(name)
    q("""create temp table ranked as with reduced as (
      select *,row_number() over(partition by d order by up_rank) u,row_number() over(partition by d order by down_rank) v,
      rank() over(partition by d order by up_pct) z,count(*) over(partition by d,up_pct) ties,count(*) over(partition by d) n
      from r where up_rank is not null and sid<>'SHARADAR:198795')
      select d,sid,u,v,n,(2*z+ties-1)*50.0/n pct, (2*(n+1)-(2*z+ties-1))*50.0/n rev from reduced""")
    check(q("""select count(*),count(distinct (r.d,r.sid)),countif(r.rise is distinct from j.u or r.fall is distinct from j.v or
      r.new_n<>j.n or abs(r.rise_pct-j.pct)>1e-10 or abs(r.fall_pct-j.rev)>1e-10 or
      (r.rise_pct is null)<>(j.pct is null) or (r.fall_pct is null)<>(j.rev is null)
      or r.ticker_hint<>s.ticker_hint or r.roc_raw is distinct from s.roc_raw)
      from r join source0 s using(d,sid) left join ranked j using(d,sid)""").fetchall()==[(14455,14455,0)],'rank')
    check(q("select count(*),count(rise),count(fall) from r where sid=? and issue='SUSPENDED_20190918'",[ID]).fetchall()==[(6,0,0)],'hold')
    q("""create temp table keys0 as select c.signal_day,c.horizon,r.sid,r.rise,r.fall,x.state x0,y.state y0,
      x.primary_zero or y.primary_zero z,x.invalid_open or y.invalid_open o,x.invalid_volume or y.invalid_volume v,
      x.cmp=3 or y.cmp=3 differ,x.cmp in (1,2,3) and y.cmp in (1,2,3) both_ok,y.c2>x.c2 terminal
      from r join days c on r.d::date=c.signal_day and c.freq='short' join flags x on x.d=c.entry::date and r.sid='SHARADAR:'||x.sid
      join flags y on y.d=c.endpoint::date and x.sid=y.sid where r.rise is not null""")
    check(q('select count(*) from keys0').fetchall()==[(9925*4,)],'keys')
    before={(r['ver'],r['branch'],r['signal_day'],r['horizon']):r for r in tab(BEFORE.parent/'逐窗核对.csv')}
    now={(r['ver'],r['branch'],r['signal_day'],r['horizon']):r for r in tab(OUT/'逐窗核对.csv')}
    check(len(before)==25296 and before.keys()==now.keys(),'window coverage')
    names=['missing','zero_volume','bad_open','bad_volume','large_diff','two_refs','has_end_event']
    fields=["x0!='ONE_KEY' or y0!='ONE_KEY'",'z','o','v','differ','both_ok','terminal']
    seen=set()
    for v,k in [('up','rise'),('down','fall')]:
        for p in ('','top_'):
            stats=','.join('count(*) filter(where '+expr+')' for expr in fields)
            for d,h,n,*xs in q(f"select signal_day,horizon,count(*),{stats} from keys0 where {k} <= {20 if p else 999999} group by 1,2").fetchall():
                key=('日线',v,str(d),str(h))
                seen.add(key)
                r=now[key]
                check(float(r['seats' if p else 'scored'])==n and all(float(r[p+u])==x for u,x in zip(names,xs)),'recount')
    check(len(seen)==48 and all(before[k]==now[k] for k in set(now)-seen),'no other change')
    return pins

def view(db,tmp,td,pins):
    file=PAGE0.parent/PAGE
    bind(file,read(PAGE0)['files'][file.name],pins)
    s=file.read_text()
    a,b=s.split('application/json">')
    original,c=b.split('</script>',1)
    obj=json.loads(original)
    groups=obj['top']
    q=db.execute
    changes=[]
    rows=['日期 方法 名次 永久ID 主档代码 百分位 ROC百分数 可评 原观察集'.split()]
    for day,n,m in q("select d,count(*),count(rise) from r group by 1 order by 1").fetchall():
        check(obj['periods']['short'][day]==[n,m+1,0,m+1],'denominator')
        obj['periods']['short'][day]=[n,m,0,m]
        for k,col in [('up','rise'),('down','fall')]:
            old=groups[k+day]
            new=[[sid[9:],t,round(p,9),float(x),None,str(v) if v else ''] for sid,t,p,x,v in q(f"""select r.sid,r.ticker_hint,{col}_pct,r.roc_raw,s.seed_date
              from r join source0 s using(d,sid) where r.d=? and {col}<=20 order by {col}""",[day]).fetchall()]
            check(len(new)==20 and all(r[0]!='198795' for r in new),'top')
            removed=set(v[0] for v in old)-set(v[0] for v in new)
            if removed:
                check(removed=={'198795'},'other change')
                changes.append((day,k,new[-1][1]))
            groups[k+day]=new
    check(sorted(changes)==sorted((r['d'],r['variant'],r['added']) for r in tab(OUT/'成员替换.csv')) and len(changes)==4,'members')
    for k in ('up','down'):
        prev=None
        delta=[]
        for d,(n,m,_,_) in sorted(obj['periods']['short'].items()):
            block=groups[k+d]
            for i,(sid,t,p,x,_,_) in enumerate(block):rows.append([d,k,i+1,'SHARADAR:'+sid,t,p,x,m,n])
            ids={a[0] for a in block}
            if prev and d not in ('2021-01-04','2024-01-02'):delta.append(len(ids-prev))
            prev=ids
        [summary]=[r for r in tab(OUT/'更替汇总.csv') if r['分支']==k and r['样本段']=='all']
        check(len(delta)==2763 and abs(statistics.mean(delta)-float(summary['可比期平均新增']))<1e-6,'adjacency')
    csvfile(tmp/'短线逐日前20.csv',rows)
    a=a.replace('短线已隔离 INOW 的历史挂牌冲突。','短线已隔离 INOW 的历史挂牌冲突和 FREDQ 停牌后评分。事后核查仅用于诊断。')
    footer='<footer><a href="短线逐日前20.csv">短线前20</a><a href="../成员替换.csv">本批 4 个变动席位</a><a href="../开盘限制.csv">开盘限制</a><a href="../历史五榜对照.html">更替和缺口</a><a href="'+(PROOF.parent/'月末前20.csv').as_uri()+'">长线前20</a></footer>'
    html=a+'application/json">'+json.dumps(obj,separators=(',',':'),ensure_ascii=False,allow_nan=False).replace('<',r'\u003c')+'</script>'+c
    html=html[:html.index('<footer>')]+footer+html.split('</footer>',1)[1]
    check('FREDQ 停牌后评分' in html,'warning')
    out=tmp/PAGE
    out.write_text(html)
    test=SCRIPT.with_name('test_history_board_ui_v32.cjs')
    check(sha(test)=='5bdf4b0bb5213f1449113490fae3961522045e1c7f7a34c4d315d1c5a79dd922','test')
    runner=td/'test.cjs'
    runner.write_text(test.read_text().replace('1cc61983b74e404bdf768d3a90be21d3efc9ccf3808c0fcf86642d89a39438ed',sha(out)).replace('123436','123840'))
    ui=json.loads(subprocess.check_output(['node',str(runner),str(out)],timeout=60))
    check(ui['checked']==6192 and ui['seats']==123840,'page')
    return ui
if __name__=='__main__':
    guard(TARGET,3<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=OUT) as t:
        td=Path(t)
        tmp=td/'out'
        tmp.mkdir()
        pins=validate(db)
        ui=view(db,tmp,td,pins)
        proof=dict(program=sha(SCRIPT),pins=pins,files={f.name:sha(f) for f in tmp.iterdir()},formal=False,returns_read=False,labels_released=0,
            checked_rows=14455,windows=48,other_windows=25248,interface=ui,scope='暂停挂牌时段和拟入场日分开。排名从旧秩重建，按端点和更新日期独验汇总。页面脚本隔离测试。')
        write(tmp/AUDIT.name,proof)
        if not TARGET.exists():tmp.rename(TARGET)
        check(read(AUDIT)==proof and all(sha(TARGET/n)==h for n,h in proof['files'].items()),'verified')
        record('05',AUDIT)
        print(AUDIT,sha(AUDIT),ui)
