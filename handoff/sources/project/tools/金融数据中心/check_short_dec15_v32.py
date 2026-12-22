"""Compare two as-delivered price snapshots for the 40 short trial seats. Fixed December replay."""
from pathlib import Path
from trial_v32 import TARGET,task_check,external_output_lock,M,guard,read,sha,check,write,csvfile,SRC,PINS,record
from verify_trial_v32 import rows
from center import O
from fractions import Fraction as F
from collections import Counter
from tempfile import TemporaryDirectory
from normalize import connect
if __name__=="__main__":
    with external_output_lock(M/'V3.2.lock'):
     task_check()
     folder=TARGET/'2026-12-15-short-6aeface4bfc1'
     p=folder/'manifest.json'
     assert sha(p)=='6aeface4bfc1bab8c4ba2bd9e3f5179d862bc854a3311b4553b47360f19dd524'
     t=read(p)
     ids={s for b in t['boards'].values() for s in b['top']}
     assert len(ids)==40
     old=O/'02_标准化数据/stocks/20261213-r1/manifest.json'
     assert sha(old)=='f5a30a16338de64b929a8ecfc358e31718eefc1d717df9988c28c1efee884a4f'
     files=[k for k in read(old)['files'] if '/year=2026/' in k]
     assert files and all(sha(Path(k))==read(old)['files'][k] for k in files)
     with connect() as db:
      raw=db.execute("""select ticker,date,low,high,close,volume from read_parquet(?) where date between '2026-12-01' and '2026-12-11' and ticker in (select unnest(?))""",[files,sorted(ids)]).fetchall()
     previous={(s,d):tuple(map(F,[lo,hi,c,v])) for s,d,lo,hi,c,v in raw}
     assert len(previous)==len(raw)
     status=Counter()
     changes=[]
     report=[]
     for d in t['days']:
      f,=[Path(k) for k in t['pins'] if k.endswith('/'+d+'.csv')]
      assert sha(f)==t['pins'][str(f)]
      selected=[r for r in rows(f) if r['ticker'] in ids]
      assert len(selected)==len(set(r['ticker'] for r in selected))==40
      for r in selected:
       s=r['ticker']
       vals=lo,hi,c,v=tuple(F(r[a]) for a in ['low','high','close','volume'])
       assert 0<lo<=c<=hi and v>=0 and r['date']==d
       before=previous.get((s,d))
       key='无重叠' if not before else '四字段相同' if before==vals else '有修订'
       status[key]+=1
       if v==0:status['零成交']+=1
       if before and before!=vals:changes.append((s,d,[a for a,x,y in zip(['low','high','close','volume'],before,vals) if x!=y]))
       report.append([s,d,key,*[r[a] for a in ['low','high','close','volume']],*([str(x) for x in before] if before else ['']*4)])
     dest=TARGET/'短线前20两版行情比对.csv'
     with TemporaryDirectory(dir=TARGET) as temp:
      f=Path(temp)/dest.name
      csvfile(f,[['代码','交易日','同源对照','现低','现高','现收','现量','原低（分数）','原高（分数）','原收（分数）','原量']]+sorted(report))
      if not dest.exists():f.rename(dest)
      else:assert sha(f)==sha(dest)
      assert len(rows(dest))==440
     meta=dict(scope='同一供应商两次收件的四字段对照，未使用独立市场源。不认定为成交证明。',prior=sha(old),source=sha(p),digest=sha(dest),changes=[list(r) for r in changes],counts=dict(status),formal=False)
     proof=TARGET/'短线前20两版行情比对.json'
     if not proof.exists():write(proof,meta)
     assert read(proof)==meta
     record('03',proof)
     print(status,changes[:5])
