"""Independent CSV reader. Uses no DuckDB, SQL predicates or previously classified data."""
import csv,datetime,hashlib,io,json,sys,zipfile
from collections import Counter
from decimal import Decimal
from pathlib import Path
from center import read,guard,check,sha,external_output_lock,M,V
from governance import PLAN,RULE,WORK,SNAP
from evidence import acquisition,save_new
def replay():
    proof=acquisition()['tables']['insiders']
    item=read(SNAP)['insiders']
    path=Path(item['path'])
    check(sha(path)==proof['sha256'],'insiders input')
    root=WORK/'内部人日期'
    root.mkdir(exist_ok=True)
    tally=Counter()
    examples=[]
    with zipfile.ZipFile(path) as z,z.open(z.namelist()[0]) as raw:
        data=csv.reader(io.TextIOWrapper(raw,encoding='utf-8-sig',newline=''),strict=True)
        columns=next(data)
        check(columns==item['fields'],'columns')
        indexes=[columns.index(k) for k in item['pk']]
        for line,row in enumerate(data,2):
            if len(row)!=len(columns):raise ValueError('width')
            filed,form=row[1],row[2]
            if line%1000000==0:guard(root)
            trans,ad,code,before,qty,after,price,amount=row[8:16]
            filed_date=datetime.date.fromisoformat(filed)
            day=datetime.date.fromisoformat(trans) if trans else None
            if day is not None and day.isoformat()!=trans:raise ValueError('date encoding')
            if ad in {'D','N'}:
                if trans or code or qty!='0' or price or amount or before!=after:
                    reason='conflict'
                elif before=='':reason='no_trade_balance_unknown'
                else:reason='no_trade'
            elif ad in {'DA','DD','NA','ND'}:
                if not day:reason='missing'
                elif day>filed_date:reason='after_filing'
                else:reason='dated'
            else:reason='unknown_code'
            group=(filed[:4],form,ad,reason)
            tally[group]+=1
            if reason in ('conflict','missing','unknown_code','after_filing') or (form.endswith('3') and trans) or (price and Decimal(price)<0) or (day and not code):
                examples.append([*[row[i] for i in indexes],reason])
    check(tally.total()==proof['rows'] and sha(path)==proof['sha256'],'source coverage')
    result=dict(version=RULE,snapshot=V,plan=sha(PLAN),program=sha(Path(__file__)),archive=proof['sha256'],fields=columns,
            rows=tally.total(),groups=[[*k,n] for k,n in sorted(tally.items())],exceptions=sorted(examples))
    dest=root/('原始包独立核验-'+sha(Path(__file__))[:16]+'.json')
    print('raw ZIP',tally.total(),len(examples),save_new(dest,result),flush=True)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'内部人原件核查.lock'):replay()
