"""Reconcile sparse review counts to source tables and separate overlapping signals."""
from quality import Q
from center import guard,read,write,check,sha,now,O,M,V,external_output_lock
from normalize import connect,quote
from pathlib import Path

def replay():
    guard(Q)
    ref=read(O/'05_检索与数据接口/候选目录.json')
    source=Q/'Q19_row_review.json'
    j=read(source)
    inv=read(M/'冻结任务.json')
    check(j['catalog']==sha(Path(ref['path']))==ref['sha256'] and set(j['tables'])==set(inv),'scope')
    out={}
    with connect() as d:
        q=d.execute
        q(f"attach '{ref['path']}' as src (read_only)")
        for t,item in j['tables'].items():
            guard(Q)
            binding=item['binding']
            check(binding['program']==sha(Path(__file__).with_name('row_review.py')) and sha(Path(item['file']))==item['sha256'],'index')
            check(binding['manifest']==sha(O/'02_标准化数据'/t/V/'manifest.json'),'manifest')
            keys=','.join(map(quote,inv[t]['pk']))
            view='src.candidate.'+quote(t)
            flags=f"read_parquet('{item['file']}')"
            n=q(f"select count(*) from {view}").fetchone()[0]
            check(n==item['rows']==item['alerts']+item['pending'],'count')
            classes=q(f"select mask,count(*) from {flags} group by mask order by mask").fetchall()
            check(sum(x[1] for x in classes)==item['alerts'],'mask counts')
            if classes:
                check(q(f'select count(*) from {view} semi join {flags} using ({keys})').fetchone()[0]==item['alerts'],'unmatched key')
            out[t]=dict(rows=n,masks=classes)
        split=q("""select formtype,count(*) filter(where coalesce(transactiondate,'')=''),
          count(*) filter(where nullif(transactiondate,'') is not null and try_cast(transactiondate as date) is null),
          count(*) filter(where try_cast(transactiondate as date)>date::date) from src.candidate.insiders group by formtype order by formtype""").fetchall()
        check(sum(sum(r[1:]) for r in split)==j['tables']['insiders']['counts']['Q17_DATE'],'date coverage')
        print(split)
        gp=q("""select ticker,dimension,date,reportperiod,gp,revenue,cor from src.candidate.fundamentals
          where abs(try_cast(revenue as decimal(38,4))-(try_cast(gp as decimal(38,4))+try_cast(cor as decimal(38,4))))>1 order by all""").fetchall()
        check(len(gp)==j['tables']['fundamentals']['counts']['Q12_GP'],'gp')
    write(Q/'Q22_replay_rows.json',dict(at=now(),catalog=ref['sha256'],status='PARTIAL',input=sha(source),
          tables=out,insider_columns=['form','blank','invalid','later'],insiders=split,gp=gp,
          scope='Key and count reconciliation; selected rule replay only. No independent issuer validation.'))
    print(j['rows'],j['alerts'],out['stocks'])
if __name__=='__main__':
    guard()
    with external_output_lock(M/'核验.lock'):replay()
