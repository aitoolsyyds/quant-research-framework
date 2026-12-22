"""Post hoc attribution only. Never modify the original returns or rankings."""
from verify_returns_v40 import X, M, METHODS, check, sha, guard, external_output_lock, read, write, connect, now
from pathlib import Path
from tempfile import TemporaryDirectory
import csv
from statistics import mean

CODE=Path(__file__).resolve()
Y=X/'独立复算-389ae5abf048'
def run(db,td):
    q=db.execute
    for p,digest in [(Y/'复验.json','59a44ea8c4e16edb2f6ca70881fbd237daf58f93077c9fd40907232b88388147'),
                     (X/'运行回执.json',read(Y/'复验.json')['source'])]:
        check(sha(p)==digest and all(sha(p.parent/k)==h for k,h in read(p)['files'].items()),p)
    db.read_parquet(str(X/'同池逐股.parquet')).create_view('p')
    db.read_csv(str(X/'逐期对照.csv')).create_view('w')
    db.read_parquet(str(Y/'重点复核.parquet')).create_view('ref')
    q("""create temp table decomp as
      with b as (select lane,d,count(*) n,sum(price_r) filter(where abs(price_r)>=.5) tails,
      sum(price_r) filter(where price_r>=.5) jumps,sum(price_r) filter(where price_r<=-.5) drops
      from p group by 1,2),
      top0 as (select lane,d,method,countif(price_r>=.5) nj,countif(price_r<=-.5) nd,
      sum(price_r) filter(where price_r>=.5) s1,sum(price_r) filter(where price_r<=-.5) s2
      from p unpivot(pos for method in (cm,cg,eq,up_r,down_r)) where pos<=20 group by 1,2,3)
      select w.lane,w.d,w.method,nj,nd,contribution_diff,
      coalesce(s1,0)/20-coalesce(jumps,0)/b.n as up_tail,
      coalesce(s2,0)/20-coalesce(drops,0)/b.n as down_tail,
      contribution_diff-up_tail-down_tail as rest from w join b using(lane,d) join top0 using(lane,d,method)""")
    q("""copy (select * from decomp order by method,d) to ? (format csv,header)""",[str(td/'逐期归因.csv')])
    q("""copy (select method,d,sid,ticker,pos,en,ex,op1,op2,vol1,vol2,price_r,cmp1,cmp2,status,events
      from ref unpivot(pos for method in (cm,cg,eq,up_r,down_r)) where pos<=20
      order by method,abs(price_r) desc nulls last) to ? (format csv,header)""",[str(td/'榜内待核.csv')])
    q("""copy (select method, year(d) as yr, count(*) as periods, sum(nj) gain_count,sum(nd) loss_count,
          avg(contribution_diff) as gap,avg(up_tail) as gain_part,avg(down_tail) as loss_part,avg(rest) other_part
          from decomp group by 1,2 order by 1,2) to ? (format csv,header)""",[str(td/'年度归因.csv')])
    rows=q("""select method,sum(nj),sum(nd),avg(contribution_diff),avg(up_tail),avg(down_tail),avg(rest)
       from decomp group by 1 order by 1""").fetchall()
    print(rows)
    check(len(rows)==5 and all(abs(r[3]-sum(r[4:]))<1e-12 for r in rows),'components')
    notes=['# 大幅涨跌对五榜的影响','','2015–2020 年开发段，按每期平均贡献差拆分，单位为百分点。保留全部原始权重与缺口。','',
      '|方法|涨幅至少 50% 席位|跌幅至少 50% 席位|大涨贡献差|大跌贡献差|其他贡献差|合计|',
      '|---|---:|---:|---:|---:|---:|---:|']
    for k,a,b,s,g,l,r in rows:
        notes.append(f'|{METHODS[k]}|{a}|{b}|{100*g:+.3f}|{100*l:+.3f}|{100*r:+.3f}|{100*s:+.3f}|')
    notes+=['','每一类均用前 20 的原权重贡献减同类在基准内的原权重贡献。50% 为事后解释涨跌来源的分界，不用于筛股、调整原结果或检验显著性。长线为一个月，短线为一个交易日。','','榜内待核.csv 同时列出大幅涨跌、端点偏差超过 1% 及缺口。cmp1 和 cmp2 分别对应入场和退出的同码开盘参照。1 相同，2 偏差不超过 1%，3 超出 1%，4 缺参照，0 参照异常。这里只定位需要复核的记录。']
    (td/'大幅涨跌归因.md').write_text('\n'.join(notes)+'\n')
    return rows

if __name__=='__main__':
    target=X/('归因-'+sha(CODE)[:12])
    guard(target,3<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not target.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                rows=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'归因.json',dict(created=now(),inputs=sha(Y/'复验.json'),results=rows,files={p.name:sha(p) for p in td.iterdir()}))
                td.rename(target)
        check(all(sha(target/k)==h for k,h in read(target/'归因.json')['files'].items()),'files')
        print(target)
