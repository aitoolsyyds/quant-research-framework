"""Read the complete supplier archive independently; require the full D009 key for every probe."""
import zipfile,io,csv
from decimal import Decimal
from collections import Counter
from pathlib import Path
from insider_nature_queue import BIND,QUEUE,WORKDIR
from center import M,V,check,sha,guard,read,external_output_lock
from evidence import acquisition,save_new
from governance import PLAN,RULE,SNAP,FIELDS
from normalize import connect
SCRIPT=Path(__file__)
RESULT=WORKDIR/('原包逐键核对-'+sha(SCRIPT)[:16]+'.json')
def run():
    guard(WORKDIR,4<<30)
    cfg=read(SNAP)['insiders'];path=Path(cfg['path']);src=acquisition()['tables']['insiders']
    check(sha(path)==src['sha256'] and sha(BIND)=='af28abe73bb3152154eef58d50484a35b6a9197273bb0914fa1a12eb86f3ec30'
          and sha(QUEUE)==read(BIND)['queue'] and sha(FIELDS)==read(PLAN)['artifacts'][FIELDS.name],'原包')
    names=cfg['fields'];pk=cfg['pk'];key=[names.index(k) for k in pk]
    with connect() as db:
        c=db.execute('select * from read_parquet(?)',[str(QUEUE)]);cols=[x[0] for x in c.description]
        wanted={tuple(r[cols.index(k)] for k in pk):dict(zip(cols,r,strict=True)) for r in c.fetchall()}
    check(len(wanted)==8487 and key==[0,1,2,3,22],'主键')
    matches=[];count=Counter();seen=set()
    aliases={'transactiondate':'vendor_day','transactionpricepershare':'vendor_price','transactioncode':'code','natureofownership':'vendor_nature',
             'directorindirect':'directness','securitytitle':'vtitle','securityadcode':'kind'}
    needed={k[0] for k in wanted}
    with zipfile.ZipFile(path) as z:
        member,=z.namelist()
        with z.open(member) as f:
            rows=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
            check(next(rows)==names,'供方字段')
            for n,row in enumerate(rows,1):
                if n%2000000==0:guard(WORKDIR,4<<30);print(n,len(matches),flush=True)
                if len(row)!=len(names):raise ValueError(('行宽',n))
                if row[0] not in needed:continue
                k=(row[0],row[1],row[2],row[3],row[22])
                if k not in wanted:continue
                check(k not in seen,'供应商源键重复');seen.add(k)
                rec=dict(zip(names,row,strict=True));probe=wanted[k]
                check(all(rec[col]==probe[a] for col,a in aliases.items()) and rec['natureofownership']==probe['nature']!=''
                     and rec['transactiondate']==probe['trade_day'] and abs(Decimal(rec['transactionshares']))==probe['qty'],'供应商字段')
                bal=rec['sharesownedfollowingtransaction']
                check((not bal and not probe['balance']) or (bal and probe['balance'] and Decimal(bal)==Decimal(probe['balance'])),'余额')
                a,b=rec['transactionpricepershare'],probe['price']
                status='EMPTY_PAIR' if a==b=='' else 'ONE_EMPTY' if not a or not b else 'EXACT' if Decimal(a)==Decimal(b) else 'PRICE_DIFF'
                check(probe['pricing']==status and not probe['eligible'],'价格')
                count[status]+=1
                matches.append(dict(pk=list(k),ordinal=n,sec=[probe['q'],probe['branch'],probe['acc'],probe['sk']],status=status,
                     shares=rec['transactionshares'],price=a,exercise=rec['priceexercisable'],amount=rec['transactionvalue'],inspect=probe['inspect_xml']))
    check(n==src['rows']==11650330 and seen==set(wanted) and dict(count)==read(BIND)['counts'],'全键')
    print(save_new(RESULT,dict(version=RULE,plan=sha(PLAN),snapshot=V,source=src['sha256'],member=member,queue=sha(BIND),dictionary=sha(FIELDS),
        program=sha(SCRIPT),scanned=n,matches=matches,counts=dict(count),eligible=False,applied=0)),dict(count))
if __name__=='__main__':
    with external_output_lock(M/'内部人原包逐键.lock'):run()
