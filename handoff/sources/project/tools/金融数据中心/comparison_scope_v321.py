"""04/05, sealed five-method benchmark audit. Do not open prices, payoffs or return labels."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,sha,check,read,write,guard,external_output_lock
from normalize import connect
from preregister_v31 import BINDINGS,validate
from trial_v32 import task_check,record,csvfile
from verify_label_boards_v32 import a,BASE,H,OUT as SEATS,REPORT as VALID,PIN,NAMES

CODE=Path(__file__).resolve()
OUT=a.OUT/('同池观察窗口-'+sha(CODE)[:12])
REPORT=OUT/'对照范围.json'
CAL=next(p for p in BINDINGS if p.name.startswith('八种期限'))
FAMILY={'long':['cm','cg','eq'],'short':['up','down']}
BIND={**PIN,VALID:'7ed54e4d5e0ed9f3f7e0c404bb346c3b088ec291dc7a8ab6ff273ee09262f8ad',
      a.PROTOCOL:'305e48525c51379b3eaf8602ad7f687234f660627789647aeec35c4f2421e1a9'}
METRICS={'missing':"entry_key!='ONE_KEY' or exit_key!='ONE_KEY'",
         'zero_volume':'zero1 or zero2','bad_open':'bad1 or bad2','bad_volume':'vbad1 or vbad2',
         'large_diff':'cmp1=3 or cmp2=3','two_refs':'cmp1 between 1 and 3 and cmp2 between 1 and 3',
         'has_end_event':'n_end_event>0'}
KEY='freq,signal_day,horizon,reason,cohort'


def setup(db):
    task_check()
    pins={}
    for p,h in {**BIND,**BINDINGS}.items():
        if p==CODE.with_name('V3.1执行手册.md'):
            check(sha(p)==h,'local frozen manual')
            pins[str(p)]=h
            p=M/p.name
        a.pin(pins,p,h)
    for p in BIND:
        check(read(p)['returns_read'] is False,'sealed')
    check(read(a.PROTOCOL)['authority_to_open'] is False and not read(a.REPORT)['authority_to_open'],'authority')
    def attached(meta,name):
        return a.pin(pins,meta.parent/name,read(meta)['files'][name])
    rules=Path(attached(a.PROTOCOL,'五榜验证规则.json'))
    validate(read(rules))
    db.execute("set timezone='America/New_York'")
    db.read_parquet(attached(CAL,'观察起止时间.parquet')).create_view('dates')
    check(db.execute("""select count(*),count(distinct(freq,signal_day,horizon)),
        countif(opened is distinct from false or cutoff>=entry or entry>=endpoint
            or (endpoint is null)<>(reason='NO_CALENDAR')) from dates""").fetchall()[0]==(11592,11592,0),'calendar')
    return pins


def compare(db,x,y):
    for left,right in [(x,y),(y,x)]:
        check(not db.execute(f"select * from {left} except all select * from {right} limit 1").fetchall(),x+' differs from '+y)


def counts(cond):
    return ','.join(f'count(*) filter(where ({cond}) and ({expr})) as {k}' for k,expr in METRICS.items())


def part(db,year,pins):
    def attach(root,meta,names):
        receipt=root/year/'核对.json'
        a.pin(pins,receipt,read(meta)['parts'][year])
        info=read(receipt)
        check(info['returns_read'] is False,'part')
        for name,alias in names:
            file=name+'.parquet'
            db.read_parquet(a.pin(pins,receipt.parent/file,info['files'][file])).create_view(alias,replace=True)
    attach(BASE,H,[('月末诊断','monthly'),('每日诊断','daily')])
    attach(SEATS,VALID,[('前20核对','checked')])
    attach(a.OUT,a.REPORT,[('日期证据','points'),('窗口核对','whole')])
    q=db.execute
    q("""create or replace temp table roster as
        select freq,d::date signal_day,cutoff,split_part(sid,':',2)::integer sid,
          pool_n,paired_n,cm_pos p1,cg_pos p2,eq_pos p3,diagnostic_grade grade from monthly
        union all select freq,d::date,cutoff,split_part(sid,':',2)::integer,pool_n,paired_n,
          up_pos,down_pos,null,diagnostic_grade from daily""")
    check(not q("""select 1 from roster group by freq,signal_day having
        count(*)<>count(distinct sid) or min(pool_n)<>count(*) or max(pool_n)<>count(*)
        or min(paired_n)<>count(p1) or max(paired_n)<>count(p1)
        or countif((p1 is null)<>(p2 is null) or (freq='long' and (p3 is null)<>(p1 is null))
                   or (p1 is not null and grade is distinct from 'C'))>0""").fetchall(),'common pool')
    q("""create or replace temp table samples as select r.*,d.horizon,d.reason,d.cohort,
        d.entry::date start_d,d.endpoint::date stop_d,x.state entry_key,coalesce(y.state,'NO_CALENDAR') exit_key,
        x.primary_zero zero1,y.primary_zero zero2,x.invalid_open bad1,y.invalid_open bad2,
        x.invalid_volume vbad1,y.invalid_volume vbad2,x.cmp cmp1,y.cmp cmp2,y.c2-x.c2 n_end_event
        from roster r join dates d using(freq,signal_day,cutoff)
        join points x on r.sid=x.sid and x.d=d.entry::date
        left join points y on r.sid=y.sid and y.d=d.endpoint::date""")
    check(q("select count(*)=4*(select count(*) from roster) from samples").fetchall()[0][0],'join size')
    check(read(a.REPORT)['mask'][2]=='end_event','event identity')
    q(f"create or replace temp view original as select {KEY},n,{','.join(METRICS)} from whole")
    q(f"create or replace temp view census as select {KEY},count(*) n,{counts('true')} from samples group by all")
    compare(db,'census','original')
    q(f"""create or replace temp table baseline as select {KEY},min(start_d) start_d,min(stop_d) stop_d,
        count(*) total,count(p1) scored,{counts('p1 is not null')} from samples group by all""")
    selected=[]
    for freq,branches in FAMILY.items():
        for i,branch in enumerate(branches,1):
            selected.append(f"""select {KEY},start_d,stop_d,sid,'{branch}' branch,p{i} pos,
                entry_key,exit_key,zero1,zero2,bad1,bad2,vbad1,vbad2,cmp1,cmp2,n_end_event from samples
                where freq='{freq}' and p{i}<=20""")
    q('create or replace temp table pick as '+' union all '.join(selected))
    q(f"""create or replace temp view original_top as select {KEY},start_d,stop_d,sid,branch,pos,
        entry_key,exit_key,zero1,zero2,bad1,bad2,vbad1,vbad2,cmp1,cmp2,n_end_event
        from checked where branch not in ('m','g')""")
    compare(db,'pick','original_top')
    q(f"""create or replace temp table leaders as select {KEY},branch,count(*) seats,{counts('true')}
          from pick group by all""")
    values=','.join(f"('{freq}','{branch}')" for freq,keys in FAMILY.items() for branch in keys)
    detail=','.join(f'coalesce(l.{k},0) top_{k}' for k in METRICS)
    q(f"""create or replace temp table matrix as select b.*,m.branch,coalesce(l.seats,0) seats,{detail}
        from baseline b join (values {values}) m(freq,branch) using(freq)
        left join leaders l using({KEY},branch)""")
    check(not q("select 1 from matrix where seats<>least(scored,20) or top_missing>missing or missing>scored").fetchall(),'subset')
    q("""create or replace temp table gaps as select freq,signal_day,horizon,cohort,reason,sid,start_d,stop_d,
        entry_key,exit_key,p1,p2,p3,n_end_event from samples where p1 is not null and
        (entry_key!='ONE_KEY' or exit_key!='ONE_KEY')""")
    check(q('select (select count(*) from gaps)=sum(missing) from baseline').fetchall()[0][0],'gap reconciliation')
    q('drop table samples')


def save_year(db,year,pins):
    dest=OUT/year
    path=dest/'回执.json'
    part(db,year,pins)
    with TemporaryDirectory(dir=OUT) as td:
        tmp=Path(td)/'check'
        tmp.mkdir()
        tables=[('同池对照','matrix','freq,signal_day,horizon,branch'),('未齐窗口','gaps','freq,signal_day,horizon,sid')]
        files={}
        for name,table,order in tables:
            p=tmp/(name+'.parquet')
            db.execute(f'copy (select * from {table} order by {order}) to ? (format parquet,compression zstd)',[str(p)])
            db.read_parquet(str(p)).create_view('copyback',replace=True)
            compare(db,table,'copyback')
            files[p.name]=sha(p)
        obj=dict(code=sha(CODE),pins=pins,files=files,returns_read=False,formal=False,grade='C')
        write(tmp/path.name,obj)
        if not dest.exists():tmp.rename(dest)
        check(read(path)==obj,'part drift')
    return path


def summary(db,parts):
    paths=[str(OUT/y/'同池对照.parquet') for y in parts]
    db.read_parquet(paths).create_view('all_windows')
    q=db.execute
    check(q('select count(*),count(distinct(branch,signal_day,horizon)) from all_windows').fetchall()[0]==(23712,23712),'full matrix')
    q("""create temp view results as select branch,horizon,cohort,reason,count(*) dates,
        countif(seats<20) under20,countif(seats=20 and top_missing>0) gap_top,
        countif(seats=20 and top_missing=0 and missing>0) baseline_only,
        countif(seats=20 and missing=0) present,
        countif(seats=20 and missing=0 and zero_volume+bad_open+bad_volume=0) basic,
        sum(scored) n,sum(missing) missing_n,sum(large_diff) diffs,sum(two_refs) compared
        from all_windows group by all""")
    check(not q('select 1 from results where dates<>under20+gap_top+baseline_only+present or basic>present').fetchall(),'buckets')
    overview=q("select * from results order by branch,horizon,cohort,reason").fetchall()
    fields='方法 期限 样本段 时间边界 期数 名单不足20 足20但前20缺端点 前20齐但同池缺端点 满20且同池端点齐 其中无零量或开盘量价异常 同池证券窗口 同池缺端点 同码开盘差异超百分之一 两端均可比'.split()
    check(len(fields)==len(overview[0]),'fields')
    with TemporaryDirectory(dir=OUT) as td:
        tmp=Path(td)
        csvfile(tmp/'分段窗口.csv',[fields]+[[NAMES[r[0]],*r[1:]] for r in overview])
        csvfile(tmp/'逐期同池对照.csv',['方法 观察日 期限 样本段 时间边界 进入日 退出日 原池 同池 前20席位 同池缺端点 前20缺端点 同池零量 同池同码开盘差异超百分之一 同池涉及终止事件'.split()]+
            q("""select branch,signal_day,horizon,cohort,reason,start_d,stop_d,total,scored,seats,missing,
            top_missing,zero_volume,large_diff,has_end_event from all_windows order by branch,horizon,signal_day""").fetchall())
        files={p.name:sha(p) for p in sorted(tmp.iterdir())}
        for p in tmp.iterdir():
            dest=OUT/p.name
            if not dest.exists():p.rename(dest)
            check(sha(dest)==files[p.name],'csv')
    return files,q("""select branch,sum(dates),sum(under20),sum(gap_top),sum(baseline_only),sum(present),sum(basic)
                  from results where horizon=1 and reason='IN_PERIOD' group by branch order by branch""").fetchall()


def run():
    guard(OUT,4<<30)
    OUT.mkdir(exist_ok=True)
    parts={}
    with connect() as db:
        pins=setup(db)
        for y in a.YEARS:
            path=OUT/y/'回执.json'
            if not path.exists():save_year(db,y,{})
            obj=read(path)
            check(obj['code']==sha(CODE) and not obj['returns_read'] and obj['grade']=='C'
                and all(sha(Path(k))==v for k,v in obj['pins'].items())
                and all(sha(path.parent/k)==v for k,v in obj['files'].items()),'resume')
            parts[y]=sha(path)
            print(y,parts[y][:8],flush=True)
        files,primary=summary(db,parts)
        proof=dict(inputs=pins,code=sha(CODE),parts=parts,files=files,primary=[list(r) for r in primary],
             returns_read=False,formal=False,authority_to_open=False,grade='C',
             scope='仅预注册同池与固定前20的端点键核对。异常计数仅统计已知命中，未到期与缺证不代表正常，不改变信号和原权重。端点齐不证明可交易、独立或方法有效。')
        if not REPORT.exists():write(REPORT,proof)
        check(read(REPORT)==proof,'proof')
        record('04',REPORT)
        print(REPORT,sha(REPORT),primary)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()
