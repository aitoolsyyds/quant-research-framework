"""Read-only C diagnostic. Existing short snapshots are embedded verbatim from the audited archive."""
from verify_direct_ary_v321 import AUDIT0,ROOT0,RANKS,check,guard,sha,read,write,external_output_lock,M,Path,connect,TemporaryDirectory,task_check,csvfile,record,DATA,PARENT
from show_issuer_history_v321 import INDEX,HTML,PAGE,SCRIPT as TEMPLATE
from collections import defaultdict
import json,subprocess,sys
SCRIPT=Path(__file__).resolve()
UI=ROOT0/('年度视图-'+sha(SCRIPT)[:12])
PROOF=UI/'页面与导出复核.json'
def inputs(db):
    task_check()
    guard(UI)
    for p,h in [(AUDIT0,'b7d7e77982461c921490ecb625e1897f342bbea83bed47831f144ff8b3530477'),
        (RANKS,'8b998184de5775a54d41b874bc3bae331b44df89e137b41bc44c19ebf8767cdd'),
        (INDEX,'9a1ba47538b0102b58c2bdf7280cba935685a1176872763ba942308ae3262f5a')]:
        check(sha(p)==h and not read(p)['returns_read'] and not read(p)['formal'],'source')
        for k,v in read(p).get('files',{}).items():check(sha(p.parent/k)==v,k)
    check(sha(TEMPLATE)==read(INDEX)['template'],'template')
    db.read_parquet(str(ROOT0/'月末全榜.parquet')).create_view('v')
    db.execute("set timezone='UTC'")
def export(db,d,dst):
    check(db.execute('select count(*) from v where d=?',[d]).fetchall()[0][0]>0,'unknown month')
    r=db.execute("""select d,sid,ticker_hint,cutoff::varchar,m_rank,m_pct,momentum_raw,mom_gap,
      g_rank,g_pct,direct_ratio,status,cm_rank,cm_pct,cg_rank,cg_pct,eq_rank,eq_pct,m_count,g_count,paired,
      reportperiod,file_day,accepted::varchar,anchor::varchar,lastupdated,post_update,accession,
      if(g_rank is null,null,gp),if(g_rank is null,null,assets),support,old_g,old_eq,hold_issue,pool_gap,venue_issue,
      'C 事后诊断' from v where d=? order by eq_rank nulls last,sid""",[d]).fetchall()
    check(len({x[1] for x in r})==len(r) and all(x[16]==i for i,x in enumerate(r[:r[0][20]],1)),'full cross-section')
    name=d+'-月末全榜.csv'
    labels='月末 永久号 主档代码 截止UTC 动量排名 动量得分 动量小数 动量缺口 毛利排名 毛利得分 毛利资产比 年报状态 同池动量排名 同池动量分 同池毛利排名 同池毛利分 等权排名 等权分 动量分母 毛利分母 同池分母 报告期 申报日 受理UTC 锚点UTC 供应商最后更新 后更新 申报编号 毛利USD 资产USD SEC依据 原毛利排名 原等权排名 限制 池缺口 交易所异议 等级'.split()
    check(len(labels)==len(r[0]),'fields')
    csvfile(dst/name,[labels,*r])
    return name
def build(db,tmp):
    old=(INDEX.parent/PAGE).read_text()
    obj=json.loads(old.split('application/json">')[1].split('</script>')[0])
    days=obj['periods']['long']
    q=db.execute
    lines=['月末 原观察集 动量可评 年报可评 同池可评 其中年报后更新 原毛利可评 原同池可评'.split()]
    for d,n,m,g,j,late,before,paired in q("""select d,count(*),count(m_rank),count(g_rank),count(eq_rank),
        countif(g_rank is not null and post_update),count(old_g),count(old_eq) from v group by 1 order by 1""").fetchall():
        check(days[d]==[n,m,before,paired],'comparison')
        days[d]=[n,m,g,j]
        lines.append([d,n,m,g,j,late,before,paired])
    check(len(lines)==133,'dates')
    csvfile(tmp/'逐月覆盖.csv',lines)
    slots=['日期 分支 名次 永久号 主档代码 得分 动量小数 毛利资产比 申报号 期末 供应商后更新 原名次'.split()]
    for k in obj['keys']['long']:
        use_gp=k in ('eq','cg','g')
        old_rank='m_rank' if k=='m' else 'old_'+k
        data=defaultdict(list)
        for d,s,t,i,x,v,g,acc,period,post,orig in q(f"""select d,sid,ticker_hint,{k}_rank,{k}_pct,momentum_raw,
                 direct_ratio,accession,reportperiod,post_update,{old_rank} from v where {k}_rank<=20 order by d,{k}_rank""").fetchall():
            check(i==len(data[d])+1 and s.startswith('SHARADAR:'),'rank')
            a0=[s[9:],t,round(x,9),v if k not in ('g','cg') else None,g if use_gp else None,
                (period+(' · 后更新' if post else ' · 收件待证')) if use_gp else '']
            data[d].append(a0)
            slots.append([d,k,i,s,t,*a0[2:5],acc if use_gp else '',period if use_gp else '',post if use_gp else '',orig])
        for d in days:
            check(len(data[d])==20,'slot coverage')
            if k=='m':check(obj['top'][k+d]==data[d],'momentum drift')
            obj['top'][k+d]=data[d]
    csvfile(tmp/'月末前20.csv',slots)
    page=HTML.replace('V3.2　','V3.2.1　').replace('2015–2025 年历史五榜','2015–2025 年历史五榜 · 原始年报对照')
    page=page.replace('仅检查历史输入和排序','长线仅取直接披露毛利的原始年报，短线沿用已复核的历史试排。仅检查历史输入和排序')
    page=page.replace('26 个月的长线同池样本不足 20 只，按实际数量展示。','132 个月的同池样本每月 300–508 只。89,716 条年报评分中有 89,427 条的供应商更新时间晚于信号日，无法证明当时已收到。')
    page=page.replace('ARY 为年报，ARQ 为连续四季。','后更新表示供应商记录在观察日后更新。此页用于事后对照，未核实当时送达。').replace("'报表分支'","'年报期末与时点'")
    links=[('逐月覆盖.csv','逐月覆盖'),('月末前20.csv','长线前 20'),('2019-11-29-月末全榜.csv','2019 年 11 月全榜'),
       ('2025-12-31-月末全榜.csv','2025 年 12 月全榜'),((ROOT0/'分支对照.csv').as_uri(),'新旧成员比较'),((PARENT/'九条财报归属.csv').as_uri(),'重组财报归属'),
       ((INDEX.parent/PAGE).as_uri(),'原年季分支与短线'),(AUDIT0.as_uri(),'独立复核')]
    page=page[:page.index('<footer>')]+'<footer>'+''.join('<a href="'+p+'">'+label+'</a>' for p,label in links)+page[page.index('</footer>'):]
    page=page.replace('__DATA__',json.dumps(obj,ensure_ascii=False,allow_nan=False,separators=(',',':')).replace('<',r'\u003c'))
    out=tmp/PAGE
    out.write_text(page)
    check(json.loads(page.split('application/json">')[1].split('</script>')[0])==obj and '26 个月的' not in page,'roundtrip')
    for d in ['2019-11-29','2019-12-31','2025-12-31']:export(db,d,tmp)
    test=SCRIPT.with_name('test_history_board_ui_v32.cjs')
    check(sha(test)=='5bdf4b0bb5213f1449113490fae3961522045e1c7f7a34c4d315d1c5a79dd922','tests')
    runner=tmp.parent/'page.cjs'
    runner.write_text(test.read_text().replace('1cc61983b74e404bdf768d3a90be21d3efc9ccf3808c0fcf86642d89a39438ed',sha(out)).replace('123436','123840'))
    info=json.loads(subprocess.check_output(['node',str(runner),str(out)],timeout=60))
    check(info['checked']==6192 and info['seats']==123840,'page')
    doc=dict(program=sha(SCRIPT),prior=sha(INDEX),annual=sha(RANKS),review=sha(AUDIT0),test=info,files={p.name:sha(p) for p in tmp.iterdir()},
        formal=False,returns_read=False,labels_released=False)
    write(tmp/PROOF.name,doc)
    if not UI.exists():tmp.rename(UI)
    check(read(PROOF)==doc and all(sha(UI/k)==v for k,v in doc['files'].items()),'export')
    record('05',PROOF)
    print(PROOF,sha(PROOF),info)
if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=ROOT0) as t:
        inputs(db)
        tmp=Path(t)/'output'
        tmp.mkdir()
        if len(sys.argv)==1:build(db,tmp)
        else:
            check(sha(SCRIPT)==read(PROOF)['program'],'binding')
            name=export(db,sys.argv[1],tmp)
            h=sha(tmp/name)
            if not (UI/name).exists():(tmp/name).rename(UI/name)
            check(sha(UI/name)==h,'export')
            print(UI/name,h)
