"""Verify daily pool transitions using SQL windows independent of the ten-session Python cache."""
from pathlib import Path
from center import sha,read,write,check,M,external_output_lock
from normalize import connect
from rolling_trial_v32 import HIST,CODE,pinned,roll
from trial_v32 import record

FOLDER=HIST/'跨日换池-d9d869cc6158'


def faults():
    def entry(d,s,t,lag):
        return (d,s,t,lag,2.,2.,None,'C',0,1,100,1,100)
    state={'days':[], 'up':[], 'down':[]}
    for i in range(10):
        roll(state,str(i),str(i-10),[entry(str(i),'s','X',str(i-10))])
    row,events=roll(state,'10','0',[entry('10','s','Z','0')])
    check(row[5]==row[10]==1 and row[8]==0 and len(events)==2,'rename reused')
    row,events=roll(state,'11','1',[entry('11','replacement','Z','1')])
    check(row[3:6]==[1,1,0] and row[10]==1 and row[8]==0,'reused symbol')
    try:
        roll(state,'12','1',[entry('12','replacement','Z','1')])
    except ValueError as exc:
        check(str(exc)=='calendar lag','unexpected error')
    else:
        raise ValueError('late lag')


def run():
    faults()
    pins,parts,cal=pinned()
    p=FOLDER/'跨日核对.json'
    check(sha(p)=='42d58daca15f0fe1b535da891ed71e713ba7e6a828dbb2af9412e3839011f486','proof')
    doc=read(p)
    check(doc['inputs']==pins and doc['code']==sha(CODE) and not doc['returns_read'],'inputs')
    tables=[]
    for year,h in doc['years'].items():
        receipt=FOLDER/year/'换池核对.json'
        check(sha(receipt)==h,'year drift')
        for n,digest in read(receipt)['files'].items():
            check(sha(receipt.parent/n)==digest,'file drift')
        tables.append(str(receipt.parent/'每日换池.csv'))
    with connect() as db:
        q=db.execute
        q("create temp table timetable as select unnest(?) as d,unnest(?) as start_day,unnest(?) as seq",
            [list(cal),list(cal.values()),list(range(len(cal)))])
        q("""create temp table independently as
             with z as (select seq,d,sid,ticker_hint as t,lag_day,start_day,roc_gap is null as ok,up_pos,down_pos,
                    lag(d,10) over w ten_rows,lag(seq) over w last_seen,lead(seq) over w next_seen,
                    lag(ticker_hint) over w last_ticker,
                    min(ticker_hint) over u low_t,max(ticker_hint) over u high_t
                 from read_parquet(?) join timetable using(d)
                 window w as (partition by sid order by d),
                        u as (partition by sid order by d rows between 10 preceding and current row))
            select seq,d,min(start_day) as start_day,count(*) n,countif(ok) scored,
             countif(lag_day is distinct from start_day) wrong_lag,
             countif(seq>0 and (last_seen is null or last_seen<>seq-1)) entered,
             countif(next_seen is null or next_seen<>seq+1) removed_next,
             countif(last_seen=seq-1 and t is distinct from last_ticker) renamed,
             countif(ok and seq>=10 and ten_rows=start_day and low_t=high_t and t is not null) kept,
             countif(ok and seq>=10 and ten_rows is not null and ten_rows<>start_day) wrong_row_origin,
             countif(ok and seq>=10 and ten_rows is null) short_history,
             string_agg(sid,' ' order by up_pos) filter(where up_pos<=20) up_ids,
             string_agg(sid,' ' order by down_pos) filter(where down_pos<=20) down_ids
             from z group by seq,d""",[list(parts.values())])
        results=q("""with verified as (select *,lag(removed_next,1,0) over(order by seq) removed,
          lag(up_ids) over(order by seq) prev_up,lag(down_ids) over(order by seq) prev_down from independently)
          select count(*),sum(wrong_row_origin),sum(short_history),sum(wrong_lag),sum(renamed),
          countif(n<>池内 or scored<>可评分 or entered<>新进 or removed<>退出 or renamed<>代码变化
          or kept<>十日连续复用 or start_day<>起点::varchar or up_ids<>追涨前20永久ID or down_ids<>反转前20永久ID
          or (seq>0 and (20-len(list_intersect(string_split(up_ids,' '),string_split(prev_up,' ')))<>追涨换入
          or 20-len(list_intersect(string_split(down_ids,' '),string_split(prev_down,' ')))<>反转换入))
          or 重新取点<>if(seq>=10,scored-kept,0) or 起算预热<>if(seq<10,scored,0))
          from verified join read_csv(?,header=true) on 交易日::varchar=d""",[tables]).fetchone()
    n,wrong,insufficient,bad_dates,renames,errors=results
    check(n==len(cal) and not bad_dates and not errors and wrong+insufficient==doc['totals']['重新取点'],'SQL disagreement '+str(results))
    out=dict(parent=sha(p),code=sha(Path(__file__)),sessions=n,wrong_if_using_row_lag=wrong,
             insufficient_prior_rows=insufficient,code_changes_in_hints=renames,
             wrong_origin=bad_dates,disagreements=errors,grade='C',formal=False,returns_read=False,
             tests=['changed_ticker','reused_symbol','bad_calendar'],
             scope='按永久编号和日历重建前后期关系，逐期核对换池、起点、两榜前20和换入。代码提示不等同历史交易代码。')
    dest=FOLDER/('独立滚动复核-'+out['code'][:12]+'.json')
    if not dest.exists():
        write(dest,out)
    check(read(dest)==out,'readback')
    record('05',dest)
    print(dest,sha(dest),out)


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):
        run()

