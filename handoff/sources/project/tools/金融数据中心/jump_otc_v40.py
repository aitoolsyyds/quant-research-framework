"""Venue evidence for unmatched extreme-return slots. No changes to eligibility."""
import csv,argparse
from pathlib import Path
from tempfile import TemporaryDirectory
from event_history import tape,ROOT
from jump_volume_v40 import OUT as J
from returns_v40 import M,guard,check,read,sha,now,write,external_output_lock
from breadth_v40 import rows,X
CODE=Path(__file__).resolve()
OUT=X/('场外成交线索-'+sha(CODE)[:12])
def run(limit):
    p=J/'复验.json'
    check(sha(p)=='2b3aa7bafb76edaf3c302d7608573c3590e579e0b21ecdeeacdd9e38f2b8075b','input')
    f=J/'逐股成交线索.csv'
    check(sha(f)==read(p)['files'][f.name],'items')
    pins={str(p):sha(p),str(f):sha(f)}
    group=[r for r in rows(f) if r['both']=='False']
    check(len(group)==7 and all('2015-01-01'<=r['en']<r['ex']<='2020-12-31' for r in group),'dates')
    budget=[limit]
    details=[]
    for r in group:
        t=r['ticker']
        for k in ['en','ex']:
            dt=r[k]
            pair=tape(dt,'FORF',budget)
            check(pair is not None,'missing file')
            meta,data=pair
            path=Path(meta['source']['path'])
            pins[str(path)]=meta['source']['sha256']
            pins[str(path.with_suffix('.json'))]=meta['meta']
            hit=data.get(t)
            matches=[(i,row[4]) for i,line in enumerate(path.read_text().splitlines()[1:-1],2)
                  if (row:=line.split('|'))[1]==t and row[5]=='O']
            check(matches==([(hit['line'],hit['raw'][4])] if hit else []),'key')
            details.append([r['d'],r['sid'],t,k,dt,r[k+'_same_symbol'],path.name,
                        hit['line'] if hit else None,hit['raw'][4] if hit else None,bool(hit and hit['positive'])])
    return details,pins

if __name__=='__main__':
    parser=argparse.ArgumentParser()
    parser.add_argument('--fetch',type=int,default=0)
    limit=parser.parse_args().fetch
    check(0<=limit<=14,'budget')
    guard(ROOT)
    guard(OUT)
    with external_output_lock(M/'V4.0.lock'):
        details,pins=run(limit)
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as t:
                td=Path(t)
                with (td/'场外报送对照.csv').open('w',newline='') as f:
                    w=csv.writer(f)
                    w.writerow('d sid ticker endpoint date original_symbol_positive file line reported_volume otc_symbol_positive'.split())
                    w.writerows(details)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,formal=False,grade='C',positive=sum(r[-1] for r in details),
                   note='同代码场外报送只标记交易场所待核。不能确认历史身份、开盘价格或实际成交。无匹配不推断未成交。',
                   files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(pins==doc['pins'] and all(sha(OUT/k)==v for k,v in doc['files'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),[(r[2],r[4],r[-1]) for r in details])

