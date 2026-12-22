"""Independent removal arithmetic for daily ranks and exact fraction recomputation for monthly panels."""
from collections import Counter,defaultdict
from fractions import Fraction as F
from itertools import groupby
from pathlib import Path
from center import M,check,read,write,guard,sha,external_output_lock
from trial_v32 import task_check,record
from verify_trial_v32 import rows
from qualified_panel_v321 import BASE,OUT,REPORT,BRIDGE,SCHEDULE,LABELS,PATCH
from normalize import connect

CODE=Path(__file__).resolve()
AUDIT=OUT/('独立重算-'+sha(CODE)[:12]+'.json')


def mid(data):
    passed=0
    lut={}
    for v,n in sorted(Counter(data.values()).items()):
        lut[v]=2*passed+n+1
        passed+=n
    return {s:lut[x] for s,x in data.items()}


def monthly(db,yr,lag,rules,held):
    z=db.execute("""select d,sid,mom_gap,gp_gap,x,y,exact,alt.reason,m_rank,m_pct,g_rank,g_pct,cm_rank,cm_pct,cg_rank,cg_pct,eq_rank,eq_pct
         from orig join alt using(d,sid) order by d,sid""").fetchall()
    for d,group in groupby(z,key=lambda x:x[0]):
        group=list(group)
        a={};b={}
        for _,s,mg,gg,x,y,exact,why,*_ in group:
            expected=None
            if s in rules:
                end,deposit=rules[s]
                if deposit and (not end or d<end):expected='ADS_OR_UNRESOLVED'
                elif end and d>=end and lag.get(d,'')<end:expected='CROSSING'
            expected=held.get((s,d),expected)
            check(why==expected,'month rule')
            if not mg and not why:a[s]=F(str(y))/F(str(x))
            if not gg and why in (None,'CROSSING'):b[s]=F(exact)
        pair=set(a)&set(b)
        x=mid({s:a[s] for s in pair})
        y=mid({s:b[s] for s in pair})
        for i,arr in enumerate([mid(a),mid(b),x,y,{s:F(x[s]+y[s],2) for s in pair}]):
            order={s:j for j,s in enumerate(sorted(arr,key=lambda s:(-arr[s],s)),1)}
            for item in group:
                s=item[1]
                rank,pct=item[8+2*i:10+2*i]
                check(order.get(s)==rank and ((pct is None and not rank) or (rank and abs(arr[s]*50/len(arr)-pct)<1e-8)),'monthly')
    return len(z)


def daily(db):
    q=db.execute
    q("""create or replace temp table cmp as select d,sid,up2,down2,up_pos,down_pos,paired_n,
            up_rank,up_pct,down_rank,down_pct,up_count,down_count,
            case when blocked is not null then blocked when ads and (lastday is null or d<lastday) then 'ADS_OR_UNRESOLVED'
             when lag_day<lastday and d>=lastday then 'CROSSING' end expected,reason
            from orig join alt using(d,sid) left join limits using(sid) left join (select 'SHARADAR:'||id sid,observation d,issue blocked from ledger where clock='day' and issue in ('UNIT_NOT_COMMON','WRONG_VENUE_AND_CLASS','DEPOSITARY_NOT_COMMON')) using(sid,d)""")
    check(not q('select 1 from cmp where expected is distinct from reason limit 1').fetchall(),'daily rule')
    q("""create or replace temp table omit as select d,up2 u,down2 v,up_pos p,down_pos r from cmp where expected is not null and up_pos is not null""")
    # Subtract the number of removed stocks ahead of each key and the contribution of each tie.
    check(q("""with counted as (
         select d,sid,count(p) n,count(*) filter (p<up_pos) a,count(*) filter (r<down_pos) b,
          sum(case when u<up2 then 2 when u=up2 then 1 else 0 end) du,
          sum(case when v<down2 then 2 when v=down2 then 1 else 0 end) dv
         from cmp left join omit using(d) group by d,sid)
         select count(*) from cmp join counted using(d,sid)
         where up_count<>paired_n-n or down_count<>paired_n-n or
            case when up_pos is null or expected is not null then
               up_rank is not null or down_rank is not null or up_pct is not null or down_pct is not null
            else up_rank is distinct from up_pos-a or down_rank is distinct from down_pos-b or
              up_pct is null or down_pct is null or abs(up_pct-50.*(up2-du)/up_count)>1e-8 or
              abs(down_pct-50.*(down2-dv)/down_count)>1e-8 end""").fetchall()==[(0,)],'daily removal')
    return q('select count(*) from cmp').fetchall()[0][0]


def main():
    task_check()
    guard(AUDIT)
    check(sha(REPORT)=='4d2cc499335bfd0c168d72c271ec2d0afad161b985b45ac522108c7d33a349f3','version')
    for p in (REPORT,BRIDGE):
        meta=read(p)
        check(not meta['formal'] and not meta['returns_read'] and not meta['labels_released'],'seal')
        for k,h in meta['pins'].items():check(sha(Path(k))==h,'binding')
        for k,h in meta['files'].items():check(sha(p.parent/k)==h,'file')
    rules={r['永久编号']:(r['最早可能转为普通股日'] or None,True) for r in rows(BRIDGE.parent/'历史类别.csv')}
    rules.update({r['永久编号']:(r['生效日'],False) for r in rows(BRIDGE.parent/'换券窗口.csv') if r['主档代码']!='SMMT'})
    days=sorted({r['日期'] for r in rows(OUT/'逐期覆盖.csv') if r['频率']=='月末'})
    lag=dict(zip(days[12:],days))
    changes={(r['日期'],r['分支'],int(r['名次']),r['原编号'],r['新编号']) for r in rows(OUT/'前20变化.csv')}
    check(len(changes)==4676 and len(days)==132,'coverage')
    results={}
    with connect() as db:
        db.read_parquet(str(PATCH.parent/'资格调整并集.parquet')).create_view('ledger')
        held={(s,d):i for s,d,i in db.execute("select 'SHARADAR:'||id,observation,issue from ledger where clock='month' and issue in ('UNIT_NOT_COMMON','WRONG_VENUE_AND_CLASS','DEPOSITARY_NOT_COMMON')").fetchall()}
        db.read_parquet(str(OUT/'资格逐键对照.parquet')).create_view('mapping')
        check(db.execute("""select count(*),count(distinct(sid,d,monthly)),countif(symbol0 is not null),countif(issue in ('UNIT_NOT_COMMON','WRONG_VENUE_AND_CLASS','DEPOSITARY_NOT_COMMON') and symbol0 is not null) from mapping""").fetchall()==[(54070,54070,52143,49245)],'coverage of exclusions')
        db.execute('create temp table limits(sid varchar,lastday varchar,ads boolean)')
        db.executemany('insert into limits values(?,?,?)',[(k,*v) for k,v in rules.items()])
        for yr,stats in read(REPORT)['stats'].items():
            for i,f in enumerate(['月末','每日']):
                db.read_parquet(str(BASE/yr/(f+'诊断.parquet'))).create_view('orig',replace=True)
                db.read_parquet(str(OUT/(yr+f+'.parquet'))).create_view('alt',replace=True)
                n=monthly(db,yr,lag,rules,held) if i==0 else daily(db)
                check(n==stats[i][0]==db.execute("select count(distinct(d,sid)) from alt").fetchall()[0][0],'bijection')
                results[yr+f]=n
                for k in (['m','g','cm','cg','eq'] if not i else ['up','down']):
                    pairs=db.execute(f"""with o as (select d,sid old,{k}_pos j from orig where {k}_pos<=20),
                        a as (select d,sid fresh,{k}_rank j from alt where {k}_rank<=20)
                        select d,j,coalesce(old,''),coalesce(fresh,'') from o full join a using(d,j) where old is distinct from fresh""").fetchall()
                    for d,j,s,t in pairs:changes.remove((d,LABELS[k],j,s,t))
            print(yr,flush=True)
    check(not changes and sum(results.values())==7612689,'changes')
    doc=dict(source=sha(REPORT),code=sha(CODE),rows=results,changes=4676,formal=False,returns_read=False,
        scope='逐年月度从原始比例复算，日度从原秩逐个扣除隔离项并复核同分，验证全部前20变化。未验证历史全池资格和收益。')
    if not AUDIT.exists():write(AUDIT,doc)
    check(read(AUDIT)==doc,'readback')
    record('05',AUDIT)
    print(AUDIT,sha(AUDIT))


if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'):main()
