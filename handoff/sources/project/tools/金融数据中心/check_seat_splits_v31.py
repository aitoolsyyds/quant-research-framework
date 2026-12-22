"""Reopen raw CSV files for split-window membership changes and compare adjustment factors."""
from decimal import Decimal, localcontext
from collections import defaultdict
import csv
from study_v31 import study, read, pin, check, PINS, M
from diagnostic_v31 import source
from research_price_reference import RAW,K

PRE=M/'V3.1研究输入/b6b381a2e7af2632/前20变化与公司行动.json'
RULE=K/'规则与范围.json'
PINS.update({PRE:'6e0bec5584933c2a095cf69792a93ab82275788082bbea4d4c26ab382a43b5d8',
    RULE:'1f5b928b10f41c141b83c063aa6f4822fd1cf7bdee61ec94904b5bc6d3932d49'})


def prepare(db):
    q=db.execute
    source(db,PRE,'替换双方行情与席位','a')
    source(db,PRE,'同代码窗口内公司行动','b')
    wanted=defaultdict(set)
    for ticker,t0,t1 in q('select ticker,t0,t1 from a where split_events>0').fetchall():
        wanted[ticker].update([t0,t1])
    inputs=read(RULE)['sources']
    prices={}
    equal=set()
    for sym,dates in sorted(wanted.items()):
        if inputs['raw'][sym]['sha256']==inputs['split'][sym]['sha256']:
            equal.add(sym)
        lookup={d.strftime('%m/%d/%Y'):d for d in dates}
        for mode in ('raw','split'):
            file=RAW.parent/mode/(sym+'.csv')
            pin(file,inputs[mode][sym]['sha256'])
            with file.open(encoding='utf-8-sig') as f:
                for row in csv.reader(f):
                    if row and row[0] in lookup:
                        key=(sym,mode,lookup[row[0]])
                        check(key not in prices,'multiple raw prices')
                        prices[key]=Decimal(row[4])
    factors=defaultdict(list)
    for sym,end,variant,sid,v in q("select ticker,t1,variant,id,value from b where action in ('split','adrratiosplit')").fetchall():
        factors[sym,end,variant,sid].append(Decimal(v))
    cases=[]
    with localcontext() as context:
        context.prec=32
        for line,side,sym,sid,start,end,p0,p1,u0,u1,q0,q1,n in q("""select variant,direction,ticker,id,t0,t1,
            p0,p1,u0,u1,q0,q1,split_events from a where split_events>0""").fetchall():
            mul=Decimal(1)
            events=factors.pop((sym,end,line,sid))
            check(len(events)==n,'event count')
            for v in events:
                mul*=v
            check(mul>0,'bad split')
            s0,s1=(prices[sym,'split',day] for day in (start,end))
            r0,r1=(prices.get((sym,'raw',day)) for day in (start,end))
            check(float(s0)==q0 and float(s1)==q1,'receipt endpoints')
            p=(Decimal(str(p1))/Decimal(str(p0)))/(Decimal(str(u1))/Decimal(str(u0)))
            other=None if r0 is None or r1 is None or min(r0,r1)<=0 else (s1/s0)/(r1/r0)
            cases.append((line,side,sid,sym,start,end,len(events),str(mul),float(p),float(other) if other is not None else None,
                abs(p/mul-1)<=Decimal('0.01'),other is not None and other==1,other is not None and abs(other/mul-1)<=Decimal('0.01'),
                sym in equal,False))
    check(not factors and len(cases)==2844,'event pairs')
    q("""create temp table basis(variant varchar,direction varchar,id varchar,ticker varchar,t0 date,t1 date,
        events int,reported_factor varchar,primary_factor double,other_factor double,near_primary boolean,
        other_constant boolean,near_other boolean,same_file boolean,released boolean)""")
    db.executemany('insert into basis values (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',cases)
    counts=q("""select variant,direction,count(*),countif(near_primary),count(other_factor),countif(other_constant),
        countif(near_other),countif(near_primary and other_constant and not near_other),countif(same_file)
        from basis group by all order by 1,2""").fetchall()
    return dict(tickers=len(wanted),identical_files=len(equal),columns=['variant','direction','windows','primary_near',
        'raw_pairs','reference_flat','reference_near','different_basis_clue','same_bytes'],counts=[list(x) for x in counts]),[
        ('拆股与两源调整比例','basis','variant,t1,id')]


if __name__=='__main__':
    study(__file__,'换榜拆股窗口原件复核','仅对双源换榜且有同码拆股或 ADR 比例事件的窗口。各源调整比例等于调整价增长倍数除以原价增长倍数。与同码事件累计比例相对相差不超过 1% 仅作线索。同源事件不能独立证明原始行情正确。',prepare,'03')
