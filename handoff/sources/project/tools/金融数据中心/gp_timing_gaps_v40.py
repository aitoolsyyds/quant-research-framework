"""Isolate the dominant long-line gap. Price cash claims as hypotheses, never as paid cash."""
import csv,math
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from returns_v40 import M,check,guard,external_output_lock,connect,read,write,now,sha,inputs,F,R
from delay_report_v40 import OUT as A,Y,X
from event_legs_v40 import DEST as C,CASH
from terminal_clauses_v32 import RAW,compact,clean
from terminal_docs_v32 import verify_doc
CODE=Path(__file__).resolve()
OUT=X/('盈利组缺口归因-'+sha(CODE)[:12])
NOTE='现金收购金额仅试算，对照和入选股同时按原权重计差，未确认实际到账或换手，不改榜。独立性只读预注册及开发段封存元数据。'
def run(db,td):
    pins=inputs(db)
    db.fetchall()
    for folder,receipt,h,f,name in [
        (X,'运行回执.json','29cf0a5622d2e8a062cb635c65389a80d3b51a2c647319e54b97879e607db1dc','同池逐股.parquet','p'),
        (C,'复验.json','62708c2e3de3db7d2a77da623fd8fbc4cdde8b965b0ac7e209d68a7da6c5f75b','收购条款情景.csv','terms0'),
        (Y,'复验.json','825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784','一日延迟逐股.parquet','y'),
        (A,'复验.json','2b37e3e387d77a6364a6cc665ff8863654acddd9e9c740f32d9097eba2a879d4','同日三时点.csv','summary0')]:
        path=folder/receipt
        check(sha(path)==h and sha(folder/f)==read(path)['files'][f],path)
        pins[str(path)]=h
        pins[str(folder/f)]=read(path)['files'][f]
        (db.read_csv if f.endswith('.csv') else db.read_parquet)(str(folder/f)).create_view(name)
    q=db.execute
    q("""create temp table gaps as select y.d,y.sid,y.ticker,y.en,y.ex,y.start2,y.end2,y.op1,y.a,y.va,
        y.cg,y.scored_n n,(scored_n+4)//5 k,y.outcome,p.events,y.additional_action,
        y.cg<=k picked,if(picked,1./k,0.)-1./n wt, coalesce(p.events=?,false) cash_only
        from y join p using(lane,d,sid,ticker,en,ex,cg) where lane='long' and new_price is null
        and identity_ok and end2<=date '2020-12-31'""",[CASH])
    check(q("""select count(*),count(distinct (d,sid)),countif(cash_only),countif(picked),sum(abs(wt))*100./70
        from gaps""").fetchone()[:4]==(350,350,110,78),'coverage')
    row=q("select missing_selected_pp+missing_others_pp,delay_lo from summary0 where method='cg' and scope='fifth' and bps=50").fetchone()
    check(abs(q('select sum(abs(wt))*100/70 from gaps').fetchone()[0]-row[0])<1e-10,'mass')
    q("""create temp table cash0 as with acts as (
      select g.sid,g.d,count(*) amount_n,max(a.date::date) event_dt,max(a.value::decimal(32,10)) amount
      from gaps g join actions a on a.ticker=g.ticker and a.action='acquisitioncash'
        and a.date::date>g.d and a.date::date<=g.ex where g.cash_only group by 1,2),
      candidates as (select g.*,a.amount_n,a.event_dt,a.amount,t.term_check,t.rel,t.digest,
        s.close::double=s.closeunadj::double and s.close::double>0 and s.open::double=g.a
           and g.a>0 and g.va>0 and g.a between s.low::double and s.high::double and s.low::double>0
           and g.outcome='ORIGINAL_EXIT_ABSENT' and a.amount_n=1 and a.amount>0 and a.event_dt>g.start2 and a.event_dt<g.ex and
           g.additional_action is null as priced,
        t.cash_scenario_r is not null and a.event_dt=t.event_day and t.vendor_value::decimal(32,10)=a.amount
           and t.op1=g.op1 and t.term_check='SAME_DATE_MENTION' as linked
      from gaps g join acts a using(sid,d)
      left join terms0 t using(sid,d,ticker)
      left join stocks s on g.ticker=s.ticker and s.date::date=g.start2
      where g.cash_only)
      select *,if(priced,amount::double/a-1,null) r,if(priced and linked,'FILING_AND_VENDOR',
        if(priced,'VENDOR_HYPOTHESIS','PENDING')) basis from candidates""")
    check(q('select count(*),count(distinct (sid,d)) from cash0').fetchone()==(110,110),'events')
    for rel,h,pos,amount,cik in q("""select t.rel,t.digest,t.first_pos,c.amount,t.cik from cash0 c
          join terms0 t using(sid,d,ticker) where c.basis='FILING_AND_VENDOR'""").fetchall():
        check(verify_doc(rel)['sha256']==h and rel.split('/')[0]==str(int(cik)),rel)
        p=RAW/rel
        pins[str(p)]=h
        s=compact(clean(p.read_text(errors='replace')))
        check(Decimal(__import__('re').search(r'\$([0-9.]*[0-9])',s[pos:pos+18])[1])==amount and 'right to receive' in s and 'cash' in s,rel)
    q("""create temp table bygroup as select coalesce(c.basis,g.outcome) bucket,count(*) seats,
         countif(g.picked) picked_n,sum(abs(g.wt))*100/70 abs_pp,
         sum(if(g.picked,g.wt,0))*100/70 sel_pp,sum(if(not g.picked,-g.wt,0))*100/70 others_pp,
         sum(g.wt*c.r)*100/70 scenario_pp
         from gaps g left join cash0 c using(sid,d,ticker) group by 1""")
    for sql,name in [('select *,abs(wt)*100/70 abs_pp from gaps order by abs_pp desc,d,sid','逐席缺口'),
        ('select *,wt*r*100/70 impact_pp from cash0 order by abs(impact_pp) desc,d,sid','现金收购试算'),
        ('select * from bygroup order by abs_pp desc','缺口分类')]:
        q('copy ('+sql+') to ? (format csv,header)',[str(td/(name+'.csv'))])
    stats={}
    deals=list(csv.DictReader((td/'现金收购试算.csv').open()))
    for b,n,k,w,a,o,v in q('select * from bygroup order by 1').fetchall():
        check(abs(w-a-o)<1e-10,b)
        if v is not None:
            names=[r for r in deals if r['basis']==b]
            delta=sum((Decimal(r['amount'])/Decimal(r['a'])-1)*((1/Decimal(r['k']) if r['picked']=='true' else 0)-1/Decimal(r['n'])) for r in names)*100/70
            check(len(names)==n and abs(float(delta)-v)<1e-10,b)
            stats[b]=dict(count=n,picked=k,abs_pp=w,impact=v)
    stats['cash_weight']=q("select sum(abs(wt))*100/70 from gaps where cash_only").fetchone()[0]
    stats['all_weight']=row[0]
    stats['fees_fixed_low']=row[1]
    reg=read(R/'五榜验证规则.json')
    check(len(reg['methods'])==5 and reg['statistics']['threshold']==0.01 and
          read(F/'开封前核对.json')['pins'][str(R/'预注册回执.json')]==sha(R/'预注册回执.json'),'registry')
    write(td/'独立性准备.json',dict(registration=sha(R/'预注册回执.json'),freeze=sha(F/'开封前核对.json'),
      design=sha(R/'五榜验证规则.json'),cohorts=reg['cohorts'],verdict=reg['verdict'],statistics=reg['statistics'],
      stages={'development':'已用于研究，不能充当独立验证','comparison':'历史接触范围及样本独立性未证，未开封收益',
      'retrospective':'仅供未来获准后回顾','forward':'未开始，固定复核点见预注册'},authorized_to_open=False,
      outstanding=['按方法、周期核对历史研究的读取与调参记录','冻结待检定义与时点并复核数据资格','取得用户单独授权后按原方案一次验证']))
    return pins,stats
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

