"""Measure paired-input availability on held trials, never read forward labels or rank."""
from collections import Counter
from pathlib import Path
from research_v3 import (M, PLAN, TASKS, MOM, GP, ROC, NATR, guard, sha, read, check,
                         workflow, write, external_output_lock)
from normalize import connect

AUDIT = M/'V3.0首批复核-1e669e576a60.json'
INDEX = PLAN/'首批研究核验-v1/逐批索引.parquet'
JOINS = {
    'long': (MOM,GP,'a.modeled_return','b.modeled_ratio','b.reason'),
    'short': (ROC,NATR,'a.modeled_roc_pct','b.modeled_natr_pct','b.numerical_status'),
}


def pair(db, files, line):
    first,second,x,y,reason=JOINS[line]
    # Keep absent and inapplicable secondary inputs visible. Risk never changes the short denominator.
    rows=db.execute(f"""select observation_date,cutoff_utc,a.formula_version,b.formula_version,
        {x} is not null,{y} is not null, a.numerical_status,{reason},
        count(*), count(distinct security_id),count(*) filter(where
        a.release_state is distinct from 'HELD_CLOCK' or b.release_state is distinct from 'HELD_CLOCK'
        or a.source_id is distinct from ? or b.source_id is distinct from ?)
        from read_parquet(?) a full join read_parquet(?) b using(security_id,observation_date,cutoff_utc)
        group by all order by all""",[first,second,files[first],files[second]]).fetchall()
    periods={}
    for day,clock,v1,v2,xok,yok,reason1,reason2,n,unique,bad in rows:
        check(n==unique and bad==0 and v1 and v2, (day,n,unique,bad))
        info=periods.setdefault(day,dict(clock=clock,versions=[v1,v2],counts=Counter(),
                                        missing_first=Counter(),missing_second=Counter()))
        check(info['clock']==clock and info['versions']==[v1,v2],'mixed period')
        counts=info['counts']
        counts['total']+=n
        counts['both' if xok and yok else 'first_only' if xok else 'second_only' if yok else 'neither']+=n
        if not xok:info['missing_first'][reason1 or 'unspecified']+=n
        if not yok:info['missing_second'][reason2 or 'unspecified']+=n
    return periods


def run():
    check(workflow()==read(TASKS),'plan')
    check(sha(AUDIT)=='519109336c5dc71e307b53c0502e99446b5c7741ee92c191576b64c677000033','audit')
    evidence=read(AUDIT)
    check(sha(INDEX)==evidence['index'] and sha(TASKS)==evidence['workflow'],'index')
    months={}
    lines={'long':{},'short':{}}
    with connect() as db:
        rows=db.execute("""select month,batch_id,source,result,result_sha256 from read_parquet(?)
                            order by batch_id""",[str(INDEX)]).fetchall()
        for month,batch,source,path,h in rows:
            check(sha(Path(path))==h==evidence['receipts'][batch]['result'],batch)
            check(source not in months.setdefault(month,{}),'duplicate')
            months[month][source]=path
        check(len(months)==132 and len(rows)==528,'scope')
        for month,files in months.items():
            for k in lines:
                periods=pair(db,files,k)
                check(periods and all(d.startswith(month+'-') for d in periods),'dates')
                lines[k].update(periods)
    summary={}
    for k,dates in lines.items():
        check(len(dates)==(132 if k=='long' else 2766),'period count')
        f,g,*_=JOINS[k]
        totals=Counter()
        missing=Counter()
        versions=Counter()
        for d,r in dates.items():
            totals.update(r['counts'])
            missing.update(r['missing_second'])
            versions[r['versions'][1]]+=1
        for idx,c in [(f,'first_only'),(g,'second_only')]:
            ref=evidence['totals'][idx]
            check(totals['total']==ref['keys'] and totals['both']+totals[c]==ref['numeric'],idx)
        check(sum(missing.values())==evidence['totals'][g]['missing'],'null reasons')
        summary[k]=dict(periods=len(dates),first=f,second=g,counts=totals,
            numeric_inputs=totals['both']+(totals['first_only'] if k=='short' else 0),
            missing_second=missing,secondary_periods=versions)
    return dict(script=sha(Path(__file__)),audit=sha(AUDIT),index=sha(INDEX),summary=summary,
                periods=lines,formal=False,returns_read=False,status='HELD_CLOCK',
                scope='同一证券、观察期和截止时点配对，仅计历史试算输入。风险独列，两种起算版本不拼接。')


if __name__=='__main__':
    guard(M)
    with external_output_lock(M/'V3.0.lock'):
        data=run()
        out=M/('V3.0历史同池输入-'+data['script'][:16]+'.json')
        guard(out)
        if not out.exists():
            write(out,data)
        check(read(out)==data,'readback')
        print(out,sha(out))
        for k,s in data['summary'].items():
            print(k,s['periods'],s['counts'],s['numeric_inputs'],s['secondary_periods'],s['missing_second'].most_common(6))
