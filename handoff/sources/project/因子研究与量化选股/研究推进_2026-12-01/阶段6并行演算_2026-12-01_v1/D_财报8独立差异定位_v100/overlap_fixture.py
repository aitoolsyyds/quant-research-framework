"""Public artificial collision cases for the two observed overwrite policies."""
from datetime import date
from fractions import Fraction
import json
from pathlib import Path

H=Path(__file__).resolve().parent


def mon(day):
    d=date.fromisoformat(day)
    return 12*d.year+d.month-1


def grid(rows):
    first={}
    last={}
    for report,filing,amount in sorted(rows):
        delay=mon(filing)-mon(report)
        if delay>6:
            continue
        start=max(mon(report)+3,mon(filing))
        for score in range(start,start+3):
            first.setdefault(score,(report,Fraction(amount)))
            last[score]=report,Fraction(amount)
    return first,last


def main():
    scenarios={
        'shifted_overlap':[('2020-06-30','2020-11-09','90'),('2020-09-30','2020-11-16','120')],
        'shared_start':[('2020-06-30','2020-12-09','70'),('2020-09-30','2020-11-16','120')],
        'excluded_delay':[('2020-03-31','2020-10-01','5'),('2020-09-30','2020-11-16','120')],
        'lag_three_overlap':[('2020-03-31','2020-07-06','100'),('2020-06-30','2020-08-14','200')],
    }
    target={'lag_three_overlap':'2020-09-01'}
    answered={}
    for name,rows in scenarios.items():
        m=mon(target.get(name,'2020-12-01'))
        a,b=grid(rows)
        assert b[m][0]==max(r for r,f,v in rows if mon(f)-mon(r)<=6 and
                            max(mon(r)+3,mon(f))<=m<=max(mon(r)+3,mon(f))+2)
        if name!='excluded_delay':
            assert a[m][0]<b[m][0]
        else:
            assert a[m]==b[m]
        answered[name]=dict(first_written=[a[m][0],str(a[m][1])],latest_report=[b[m][0],str(b[m][1])])
    out=H/'artificial_collision_result.json'
    with out.open('x') as f:json.dump(answered,f,ensure_ascii=False,indent=2)
    print('D100_ARTIFICIAL_OVERLAP',len(answered),flush=True)

if __name__=='__main__':
    main()
