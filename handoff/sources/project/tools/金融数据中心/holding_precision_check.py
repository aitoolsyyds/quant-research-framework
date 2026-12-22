"""Independent SQL over all normalized 13F partitions. Never infer true holdings from rounding."""
from collections import Counter
import csv
from pathlib import Path
import sys

from center import M,V,guard,check,sha,read,external_output_lock
from evidence import acquisition,save_new,commit
from governance import WORK,PLAN,RULE,QUEUE
from holding_precision import OUT as RAW, SCRIPT as READER
from normalize import connect
from quote_check import checked_manifest

SCRIPT=Path(__file__)
OUT=RAW/'分区独立复核'/sha(SCRIPT)[:16]
PRIOR='ddf44208b38d42e4baab9b17f2be5e21987fc236fee713a237b05d38987fd865'
AXES={'holdings_investor':('investorid','holdings'),'holdings_ticker':('ticker','holders')}
NEAREST="""display_value*200000 >= (2*display_pct-1)*denom
           and display_value*200000 < (2*display_pct+1)*denom"""

def convert(col,scale=1):
    return f"cast(({col}::decimal(22,{scale}))*{10**scale} as bigint)"

def axis(db,t):
    key,role=AXES[t]
    parts=[]
    for kind in ('shr','cll','put','wnt','dbt','prf','fnd','und'):
        parts.append(f"select date,{key} as id,'{kind.upper()}' as kind,{kind}{role}::bigint as n,"
                     f"{convert(kind+'value')} as money,{convert(kind+'units')} as qty from {t}")
    db.execute('create or replace temporary view reported as '+' union all '.join(parts))
    db.execute(f"""create or replace temp table grouped as
        select date,{key} as id,securitytype kind,count(*) np,sum({convert('value')})::bigint mv,
          sum({convert('units')})::bigint qu from holdings group by 1,2,3""")
    db.execute("""create or replace temp table by_class as
       with aligned as (select date,id,kind,n,coalesce(np,0) np,money,qty,coalesce(mv,0) mv,coalesce(qu,0) qu
         from reported full join grouped using(date,id,kind))
       select *,greatest(2*money-1,2*mv-np,0) low_val,least(2*money+1,2*mv+np) high_val,
       greatest(2*qty-1,2*qu-np,0) low_units,least(2*qty+1,2*qu+np) high_units from aligned""")
    check(db.sql("""select count(*) from by_class where n is null or n<>np or
          (np=0 and (money<>0 or qty<>0))""").fetchall()==[(0,)],'count/coverage drift')
    db.execute(f"""create or replace temp table {t}_detail as
       with subtotal as (select date,id,sum(n) positions,sum(mv) raw_val,sum(low_val) ll,sum(high_val) hh,
        count(*) filter(mv<>money) vd,count(*) filter(qu<>qty) ud,
        count(*) filter(low_val>high_val or low_units>high_units) unstable
        from by_class group by date,id),
       per_item as (select date,id,positions,raw_val,vd,ud,unstable,
          {convert('totalvalue')} display_value,{convert('percentoftotal',3)} display_pct,ll,hh
          from subtotal join (select *,{key} id from {t}) using(date,id))
       select *,greatest(ll,display_value*2-1) lb,least(hh,display_value*2+1) ub,
          sum(display_value) over(partition by date) denom from per_item""")
    return db.sql(f"""select date,id,kind,low_val,high_val,low_units,high_units from by_class
      where low_val>high_val or low_units>high_units""").fetchall()

def year(db,yr,inputs,raw):
    for t,filename in inputs.items():
        db.read_parquet(filename,hive_partitioning=False).create_view(t,replace=True)
    issues={t:axis(db,t) for t in AXES}
    db.execute("""create or replace temporary view bounds as select date,max(a) as dl,min(b) as dh,
               (max(a)>0 and max(a)<=min(b) and sum(fails)=0) feasible
        from (""" + ' union all '.join(f"""select date,sum(lb) a,sum(ub) b,
                  sum(unstable)+count(*) filter(lb>ub) fails from {t}_detail group by 1""" for t in AXES)
               + """) g group by date""")
    totals={}
    for t in AXES:
        db.execute(f"""create or replace temporary view evaluated as select *,
          ({NEAREST}) as nearest,
          feasible and (lb*200000>(2*display_pct+1)*dh or ub*200000<(2*display_pct-1)*dl) outside_range
          from {t}_detail join bounds using(date)""")
        summary=db.sql("""select date,sum(vd),sum(ud),sum(positions),count(*),count(*) filter(raw_val<>display_value),
          sum(display_value),sum(display_pct),sum(lb),sum(ub),count(*) filter(display_pct=0),
          count(*) filter(outside_range),count(*) filter(not nearest),count(*) filter(not feasible)
          from evaluated group by 1""").fetchall()
        names='value_diff unit_diff positions summary total_diff total_tenths sum_milli_pct lo hi zero_pct outside rounded_diff unresolved'.split()
        exceptions={date:[] for date,*_ in summary}
        for date,code,kind,*values in issues[t]:
            exceptions[date].append([code,kind.lower(),*values])
        for d,code,lo,hi in db.sql('select date,id,lb,ub from evaluated where lb>ub').fetchall():
            exceptions[d].append([code,'total',lo,hi])
        for d,code,p,lo,hi in db.sql('select date,id,display_pct,lb,ub from evaluated where outside_range').fetchall():
            exceptions[d].append([code,'percent',p,lo,hi])
        totals[t]={}
        for day,*values in summary:
            result=dict(zip(names,values,strict=True))
            check(result==raw[day]['axes'][t]['counts'] and sorted(exceptions[day])==sorted(raw[day]['axes'][t]['exceptions']),
                  'ZIP/SQL mismatch '+day+' '+t)
            totals[t][day]=result
        check(set(totals[t])==set(raw),'dates '+yr)
    limits=db.sql('select date,dl,dh,feasible from bounds').fetchall()
    check({d:(a,b,ok) for d,a,b,ok in limits}=={d:(r['lower20'],r['upper20'],r['usable_as_diagnostic']) for d,r in raw.items()},
          'denominator drift')
    return totals

def run(trial,register):
    guard(OUT,6<<30)
    proof=acquisition()['tables']
    files={t:checked_manifest(t,proof) for t in ('holdings',*AXES)}
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name] and sha(READER)==read(RAW/'范围.json')['program'],'frozen rules')
    prior,=[p for p in (WORK/'机构持仓勾稽').glob('*/独立复算回读.json') if sha(p)==PRIOR]
    old=read(prior)
    with QUEUE.open(encoding='utf-8-sig') as src:
        tasks=[j for j in csv.DictReader(src) if j['parent']=='Q22' and j['dataset'] in files]
    check({j['input']:j['expected_sha256'] for j in tasks}=={p:h for table in files.values() for p,h in table.items()},'queue')
    if trial:
        paths={p.stem:sha(p) for p in RAW.glob(trial+'-??-??.json')}
    else:
        raw_manifest=read(RAW/'原包回读.json')
        paths=raw_manifest['dates']
        check(len(paths)==old['quarters'] and raw_manifest['policy']==sha(RAW/'范围.json'),'quarters')
    target=OUT/'试验'/trial if trial else OUT
    target.mkdir(exist_ok=True,parents=True)
    cfg=dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),policy=sha(RAW/'范围.json'),
             raw=paths,files=files,prior=PRIOR,trial=trial,
             design='按证券类别分列，用整数和十进制定点重算每季两个方向。零类别不生成金额，舍入边界另测。')
    policy=save_new(target/'规则与范围.json',cfg)
    byyear={}
    summary={t:Counter() for t in AXES}
    with connect() as db:
        check(db.sql(f"""select count(*) from (values
            (0,0,200000,true),(1,0,200000,false),(1,1,200000,true),(2,1,200000,true),
            (3,1,200000,false),(3,2,200000,true),(123,123,100000,true),(9,8,100000,false))
            as tests(display_value,display_pct,denom,expected) where ({NEAREST})<>expected""").fetchall()==[(0,)],'scale')
        check(db.sql('select 2*10-1<=2*9+1,2*11-1<=2*9+1').fetchall()==[(True,False)],'rounding boundary')
        for y,h in sorted(old['years'].items(),reverse=True):
            if trial and trial!=y:
                continue
            dates=[d for d in paths if d.startswith(y+'-')]
            check(sha(prior.parent/(y+'.json'))==h,'old receipt')
            reference=read(prior.parent/(y+'.json'))
            check(len(dates)==reference['quarters'],'calendar coverage '+y)
            raw={}
            for d in dates:
                path=RAW/(d+'.json')
                check(sha(path)==paths[d] and read(path)['policy']==cfg['policy'],'raw quarter')
                raw[d]=read(path)
            inputs={}
            for t,sources in files.items():
                inputs[t],=[p for p in sources if Path(p).parent.name=='year='+y]
            dest=target/(y+'.json')
            if not dest.exists():
                guard(dest,4<<30)
                output=year(db,y,inputs,raw)
                check(sha(SCRIPT)==cfg['program'],'script changed')
                save_new(dest,dict(policy=policy,year=y,metrics=output))
                print(y,len(dates),flush=True)
            result=read(dest)
            check(result['policy']==policy and result['year']==y,'year drift')
            for t in AXES:
                analog={'value_diff':'value_mismatch','unit_diff':'units_mismatch','positions':'rows',
                        'summary':'summary_rows','total_diff':'total_mismatch'}
                for key,field in analog.items():
                    check(sum(row[key] for row in result['metrics'][t].values())==reference['stats'][t][field],key)
                for day,values in result['metrics'][t].items():
                    check(values==raw[day]['axes'][t]['counts'],'replay drift')
                    summary[t].update(values)
            byyear[y]=sha(dest)
    print({t:dict(v) for t,v in summary.items()})
    if trial:
        check(len(byyear)==1 and not register,'trial cannot register')
        return
    check(all(v['positions']==proof['holdings']['rows'] and v['summary']==proof[t]['rows'] for t,v in summary.items()),'totals')
    result=dict(snapshot=V,version=RULE,plan=sha(PLAN),states={j['id']:'PARTIAL' for j in tasks},binding=policy,
        raw_manifest=sha(RAW/'原包回读.json'),quarter_count=len(paths),years=byyear,counts={t:dict(v) for t,v in summary.items()},
        limitations='按字典和显示精度复查。口径和同源还原不能证明真实金额、原申报、管理人、证券和可用性。未发放资格。')
    path=target/'独立双向金额复核.json'
    if register:
        save_new(path,result)
        commit({j['id']:('PARTIAL',path) for j in tasks})
    check(read(path)==result,'readback')
    print(path,sha(path),len(tasks))

if __name__=='__main__':
    with external_output_lock(M/'机构持仓独立精度.lock'):
        check(not sys.argv[1:] or sys.argv[1:] in (['--register'],['--trial']),'command')
        run('2026' if '--trial' in sys.argv else '', '--register' in sys.argv)
