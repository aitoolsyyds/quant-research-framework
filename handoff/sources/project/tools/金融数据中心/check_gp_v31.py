"""Exact arithmetic replay of existing outputs only. Link previous windows without creating substitute scores."""
from fractions import Fraction
from collections import Counter
from pathlib import Path
from diagnostic_v31 import PRIOR, PINS, source, run, check, pin, read, M
from research_gp_packages import REPORT as PK
from coverage_v31 import INDEX, GP

EARLY=M/'V3.1研究分级/2f246f67150c38e9/同分支早期窗口核对.json'
PINS.update({PK:'0511fc47d2fb33314992583ce0da64831b0928583d8996fb5ea6c986fcb91d6b',
    INDEX:'880a08a88dde072d0f83ace3abf487b47a30a3819060a30309f02fdec4e73cc7',
    EARLY:'8dac127817319ecbabdf8cb019858612d2107a00f2f29f2701f4f83dfe2c1979'})


def prepare(db):
    q=db.execute
    source(db,EARLY,'旧锚点分流','held')
    source(db,PK,'输入与季包','src')
    files=[pin(Path(p),h) for p,h in q('select result,result_sha256 from read_parquet(?) where source=?',
            [str(INDEX),GP]).fetchall()]
    check(len(files)==132,'batch count')
    db.read_parquet(files).create_view('raw')
    check(q("""select count(*),count(distinct(security_id,observation_date)),count(modeled_ratio),
       countif(release_state is distinct from 'HELD_CLOCK') from raw""").fetchone()
        ==(346942,346942,210700,0),'frozen census')
    inputs={}
    for idx,sid,dim,end,currency,asset,gp,sales,cost in q("""select idx,security_id,dimension,reportperiod,
            currency,assets,gp,revenue,cor from src where used_count>0""").fetchall():
        check(idx not in inputs,'duplicate source')
        inputs[idx]=(sid,dim,end,currency,asset,gp,sales,cost)
    stats=Counter()
    previous={}
    matched=0
    invalid=[]
    for sid,d,route,period,ary,arq,value,exact,reason in q("""select security_id,observation_date,route,
       reportperiod,annual_ordinals,quarter_ordinals,modeled_ratio,exact,reason
       from raw order by observation_date,security_id""").fetchall():
        if value is None:
            if reason=='MODEL_ANCHOR_AFTER_CUTOFF':
                matched+=1
            continue
        ids=tuple(ary if route=='ARY' else arq)
        parts=[inputs[k] for k in ids]
        check(len(ids)=={'ARQ':4,'ARY':1}[route] and parts[-1][2]==period
              and all(x[:2]==(sid,route) for x in parts),'identity')
        key=sid,route,ids
        previous.setdefault(key,[]).append(d)
        try:
            if route=='ARY' and parts[-1][5]:
                numerator=Fraction(parts[-1][5])
                method='annual'
            else:
                numerator=sum(Fraction(x[6])-Fraction(x[7]) for x in parts)
                method='quarterly' if route=='ARQ' else 'annual_fallback'
            rebuilt=numerator/Fraction(parts[-1][4])
            check(rebuilt==Fraction(exact) and float(rebuilt)==value,'fraction or float mismatch')
        except (ValueError,TypeError,ZeroDivisionError) as error:
            invalid.append((sid,d,type(error).__name__))
            continue
        stats[method]+=1
    check(matched==111517 and not invalid,(matched,len(invalid),invalid[:3]))
    checks=Counter()
    for sid,d,route,ids,prev,n,evidence in q("""select security_id,d,route,earlier_ids,previous_d,
        prior_count,evidence_match from held""").fetchall():
        dates=[x for x in previous.get((sid,route,tuple(ids or ())),[]) if x<d]
        check((dates[-1] if dates else None)==prev and len(dates)==(n or 0),'prior day')
        checks['previous' if dates else 'no_prior_match']+=1
        if evidence:
            check(bool(dates),'evidence without prior')
            checks['prior_evidence']+=1
    check(checks['previous']==70529 and sum(stats.values())==210700,'counts')
    q("""create temp table by_month as select observation_date,route,count(*) verified
          from raw where modeled_ratio is not null group by 1,2""")
    return dict(existing=dict(stats),previous=dict(checks),positions=len(inputs),distinct_windows=len(previous)),[
        ('原值算术分月','by_month','observation_date,route')]


if __name__=='__main__':
    run(__file__,'原毛利比率精确复验','仅复核已出值的分数和浮点、较早窗口历史关联。未验证原始申报首次公开、单位或身份连续性，不回填。',prepare)
