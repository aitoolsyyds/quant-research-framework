"""Review the seven event gaps among combination-only seats, without revising frozen returns."""
from pathlib import Path
from tempfile import TemporaryDirectory
import csv,re
from decimal import Decimal
from returns_v40 import M,guard,check,external_output_lock,connect,read,write,now,sha
from verify_returns_v40 import X
from event_legs_v40 import load,DEST as E
from long_common_v40 import OUT as L
from industry_v40 import OUT as I,COMMON
from terminal_clauses_v32 import compact,clean,RAW
from terminal_docs_v32 import verify_doc
CODE=Path(__file__).resolve()
OUT=X/('组合独有席位-'+sha(CODE)[:12])
NOTE='只读核对冻结的等权前20独有席位。原榜与基准同时保留原权重。合同情景按普通持有人现金请求权，不推断税费、到账或再投。更名与买方事件按继续持有且未参与要约试算，非正式收益。'
EXTRA={
 'EXAC':('913165/000091316518000015/exacform8-k2018specialmeet.htm','d76649e6a2c0e667568e2c4d6fe02b954f0f28f4a530159427fe3439acfd49de','february 14, 2018'),
 'MAMS':('832488/000143774919020301/mamsg20191019_8k.htm','bc8b6c34bc929ff0a6a51bfadccf30dc7865af44ae3afef289882e23849c571c','merger became effective on october 21, 2019'),
 'GAIA':('1089872/000119312516648376/d222780d8k.htm','7cd0e1477a6c3061a7a052414ac8a2f39f3022254c7419205ec354599d1cb851','will continue to trade on the nasdaq global market under the symbol'),
 'ALTR':('1701732/000119312518348853/d672152d8k.htm','c0db1718ae4c83cad24ffe1147bc2842701a7ba886af7edcaac570b17aca5e01','completed the acquisition of datawatch')}
def run(db,td):
    pins=load(db)
    def pin(p,h):
        check(sha(p)==h,p)
        pins[str(p)]=h
        return str(p)
    for p,h in [(L,COMMON),(I,'75c47d4fd2d69b2b2444b02856614290fa3569c400cd7b6783f6415ade6fa8f1'),(E,'62708c2e3de3db7d2a77da623fd8fbc4cdde8b965b0ac7e209d68a7da6c5f75b')]:
        pin(p/'复验.json',h)
    for p,f,view in [(L,'同池键与证据.parquet','u'),(I,'历史行业及资产规模.parquet','i')]:
        db.read_parquet(pin(p/f,read(p/'复验.json')['files'][f])).create_view(view)
    deals={r['ticker']:r for r in csv.DictReader(open(pin(E/'收购条款情景.csv',read(E/'复验.json')['files']['收购条款情景.csv']))) if r['ticker'] in ['PLNR','SYNT','CASM']}
    q=db.execute
    q("set timezone='America/New_York'")
    q("""create temp table z as select a.*,u.cm,u.cg,u.eq,u.cutoff,u.cik,u.accession,u.accepted,u.tier,u.identity_hint,
      u.anchor,u.vendor_post_update_flag,i.fs_filed,i.file_day,p.identity_ok,p.state1,p.state2,i.clock_ok
      from seats a join u using(d,sid,ticker) join i using(d,sid,ticker)
      join panel p using(lane,d,sid,ticker,en,ex)
      where a.method='eq' and u.eq<=20 and u.cg>20 and u.cm>20 and p.eq=a.pos and u.eq=a.pos
       and p.cm=u.cm and p.cg=u.cg and p.status=a.status and p.op1=a.op1 and a.scored_n=u.scored_n
       and p.op2 is not distinct from a.op2 and p.price_r is not distinct from a.price_r""")
    stats=q("""select count(*),count(distinct (d,sid)),count(distinct sid),count(distinct d),countif(tier='higher'),
       countif((clock_ok and identity_ok and accepted<cutoff and anchor<=cutoff and state1='OK'
         and d<en and en<ex and year(ex)<=2020 and va>0) is not true),
       count(price_r),countif(status='EXIT_ABSENT'),countif(status='EVENT'),
       countif(identity_hint='LAST_VENUE_ONLY'),countif(vendor_post_update_flag),min(d-accepted::date),
       countif(positive_days<20),countif(div_due) from z""").fetchall()[0]
    check(stats[:9]==(583,583,123,70,540,0,576,5,2),stats)
    q("copy (select * from z order by d,pos) to ? (format parquet,compression zstd)",[str(td/'组合独有583.parquet')])
    affected=q("""select z.ticker,z.cik,z.d,z.sid,z.scored_n,z.en,z.ex,z.op1,z.op2,z.ca,z.ua,z.state2,
           a.action,a.date::date,a.value,z.vb,z.scale_error,z.div_due
        from z join actions a on a.ticker=z.ticker and a.date::date between z.en and z.ex
        where z.status<>'OK' and a.action in ('acquisitioncash','acquisitionof','namechangeto') order by z.d""").fetchall()
    check(len(affected)==7 and {r[0] for r in affected}==set(EXTRA)|set(deals),'events')
    data=[]
    for sym,cik,d,sid,n,en,ex,op,close,ca,ua,state,action,day,amount,vb,error,div in affected:
        if sym in EXTRA:
            rel,h,term=EXTRA[sym]
        else:
            found=deals[sym]
            rel,h,term=found['rel'],found['digest'],'right to receive'
            check(found['d']==str(d) and found['sid']==sid and found['term_check']=='SAME_DATE_MENTION' and found['cash_scenario_r'],'deal')
        check(verify_doc(rel)['sha256']==h and rel.split('/')[0]==str(int(cik)),sym)
        text=compact(clean(Path(pin(RAW/rel,h)).read_text(errors='replace')))
        check(term in text and ca==ua and not div and en<day<ex,sym)
        if action=='acquisitioncash':
            check(close is None and 'right to receive' in text and 'cash' in text,sym)
            token='$'+format(Decimal(amount),'.2f')
            check(any('right to receive' in text[max(0,m.start()-110):m.start()] and 'cash' in text[m.end():m.end()+80]
                  for m in re.finditer(re.escape(token),text)),sym)
            price=float(amount)
            note='CASH_TERMS_UNPAID_PROOF_MISSING'
            if sym=='MAMS':note='LAST_QUOTE_OCT18_EFFECTIVE_OCT21_PAYMENT_UNKNOWN'
        else:
            check(state=='OK' and vb>0 and close>0 and error<0.00001,sym)
            price=close
            note='ACQUIRER_CONTINUES'
            if sym=='GAIA':
                tender='1089872/000119312516644588/d218361d8k.htm'
                check('tender offer' in compact(clean(Path(pin(RAW/tender,'d14e3e6ee69acf61c47cb8ac2dbe477f084c2c262c9c9195a4bc2433d4a541ea')).read_text(errors='replace'))),'tender')
                note='RENAME_NO_TENDER_ASSUMED'
        r=price/op-1
        data.append([sym,d,en,ex,day,action,n,op,price,r,100*r*(1/20-1/n)/70,note,rel,h])
    with (td/'七席事件情景.csv').open('w') as f:
        w=csv.writer(f)
        w.writerow(['ticker','signal','entry','end','vendor_day','action','n','open','scenario_exit','r','delta_monthly_pp','boundary','filing','sha256'])
        w.writerows(data)
    db.read_csv(str(td/'七席事件情景.csv')).create_view('events7')
    delta=q("""select sum((scenario_exit/op1-1)*(0.05-1.0/scored_n))*100/70 from events7 e join z
         on e.ticker=z.ticker and e.signal=z.d""").fetchall()[0][0]
    check(abs(delta-sum(r[10] for r in data))<1e-12,'overlap')
    return pins,dict(rows=stats,monthly_pp=delta,cash_only_pp=sum(r[10] for r in data if r[5]=='acquisitioncash'),
      columns='seats,keys,ids,months,higher,clock_or_entry_failure,priced,absent,event,last_venue_only,later_update,min_accept_lead_days,thin,div')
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

