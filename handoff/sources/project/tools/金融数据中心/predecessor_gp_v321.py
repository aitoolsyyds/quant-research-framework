from whole_pool_clock_v321 import *
from terminal_docs_v32 import RAW,verify_doc,fetch
from issuer_recheck_v321 import DEST,PROOF
from filing_history import clean
import history_boards_v32 as b
def primary():
 result={}
 with ZipFile(PACKAGE) as z:
  for t,c,start,stop in [('MSON','0000880432','2019-08-01','2019-12-31'),('FCFS','0000840489','2021-12-01','2022-05-01'),('ADTN','0000926282','2022-07-01','2022-12-30')]:
   u=read(PROOF)['filings'][t]
   for a,form,items,d,p,ts,doc,num in filings(z,c,''):
    if start<=d<=stop and (form in ('10-Q','10-K','8-K12B','8-K12B/A') or a==u['accession']):
     rel=str(int(c))+'/'+a.replace('-','')+'/'+doc
     result[a]=(t,c,form,d,p,ts,rel,num)
 return result

from fractions import Fraction
import research_gp_windows as win
from show_issuer_history_v321 import attach,INDEX,prepare
from research_gp_replay import roster,month,CAL
from verify_issuer_recheck_v321 import VERIFY
CODE=Path(__file__).resolve()
TARGET=DEST/('财报归属-'+sha(CODE)[:12])
REVIEW=TARGET/'核对.json'
def load_inputs(db,pins):
    prepare()
    for p,h in [(PROOF,'f6f6e199d3a6f329ec9ef15219b1dc2ddc2ea40a453f4d580e4f0b09e01a5972'),
        (INDEX,'9a1ba47538b0102b58c2bdf7280cba935685a1176872763ba942308ae3262f5a'),
        (VERIFY,'3ab4619c76a45cb26d4fd5ff5906c49d3cc675338efdba4be961811941cd07ea'),
        (CAL,'da2ef1d5961a59f1e42581b83c45fa574de93f42a40255010300a7784040be14'),
        (win.REPORT,'7e36351560045cb3fd7c0d66a0d0b6a7d46d58bad826a276db7ffd0e0e0e3f7e')]:
        bind(p,h,pins)
    for p in (b.MASTER,b.CENSUS,b.LINKS):bind(p,b.PINS[p],pins)
    for name,p,f in [('长线逐键',b.CENSUS,'长线逐键'),('原报时间引用',b.LINKS,'原报时间引用'),
                    ('history',win.REPORT,'历史窗口'),('events0',PROOF,'关联明细')]:
        n=f+'.parquet'
        db.read_parquet(bind(p.parent/n,read(p)['files'][n],pins)).create_view(name)
    t=win.BATCH/'输入与季包.parquet'
    db.read_parquet(bind(t,read(win.REPORT)['source'][str(t)],pins)).create_view('rawgp')
    db.read_parquet(str(b.MASTER)).create_view('master')
    attach(db,'long',sorted(read(H)['parts']))
    db.execute("set timezone='America/New_York'")

TEXT={
'0001213900-19-017267':['Gross profit 27,280,152','Total assets $ 29,951,299'],
'0001213900-19-019217':['one share of New Misonix common stock for each share of Old Misonix'],
'0001213900-19-022379':['Total assets $ 175,403,046 $ 29,951,299','results of operations of Solsys are included in our consolidated statement of operations for the period September 27, 2019 through September 30, 2019'],
'0001193125-21-359396':['became the successor issuer to FirstCash'],
'0001193125-21-361180':['the successor issuer to FirstCash'],
'0000840489-22-000035':['Includes the results of operations for AFF for the period December 17, 2021 to December 31, 2021','each outstanding share of FirstCash, Inc. was converted into an equivalent corresponding share'],
'0001193125-22-190213':['the right to receive one share of common stock'],
'0001193125-22-191241':['successor issuer to ADTRAN, Inc.'],
'0000950170-22-015058':['as the predecessor registrant to ADTRAN Holdings, Inc.'],
'0000950170-22-023803':['ADTRAN was determined to be the accounting acquirer of ADVA']}
def run(db,tmp):
    pins={}
    load_inputs(db,pins)
    bind(RECEIPT,BIND[RECEIPT],pins)
    check(verify()==BIND[RECEIPT],'SEC')
    pins[str(PACKAGE)]=read(RECEIPT)['digest']
    docs=primary()
    refs={}
    for a,(t,c,form,d,p,ts,rel,num) in docs.items():
        meta=verify_doc(rel)
        f=RAW/rel
        bind(f,meta['sha256'],pins)
        bind(f.with_suffix(f.suffix+'.json'),meta['receipt'],pins)
        text=clean(f.read_text(errors='replace')).lower()
        refs[a]=dict(ticker=t,cik=c,form=form,period=p,accepted=ts,file_number=num,rel=rel,
          positions=[text.index(s.lower()) for s in TEXT.get(a,[])],**meta)
    check(len(refs)==11 and TEXT.keys()<=refs.keys(),'issuer set')
    q=db.execute
    q("""create temp table hit9 as select m.d,m.sid,m.ticker_hint,m.g_rank,m.eq_rank,m.cutoff,m.exact,m.route,
         m.reportperiod,c.ids,w.cik,w.reported,w.original,w.scope_status,w.fy_doc,w.now_doc,x.acc
       from board m join events0 x using(d,sid)
       join 长线逐键 c on c.security_id=m.sid and c.d=m.d
       join history w on w.security_id=m.sid and w.d=m.d
       where x.g_rank is not null and m.reportperiod::date<x.joint::date""")
    q("""create temp table legs as with k as (select *,unnest(ids) idx,generate_subscripts(ids,1) leg from hit9)
        select k.*,l.accession,l.form,l.received_from,l.filed,z.reportperiod leg_end,z.assets::bigint assets,
        if(k.route='ARY',z.gp::bigint,z.revenue::bigint-z.cor::bigint) amount,z.asset_aligned,z.alert,z.risk,z.q4
        from k join 原报时间引用 l using(idx) join rawgp z using(idx)
        where l.security_id=k.sid and z.security_id=k.sid and l.dimension=k.route and z.dimension=k.route
        and l.cik=k.cik and z.cik=k.cik and not l.clock_conflict and not l.amended and not l.multiple_versions
        and l.subjects=1 and z.currency='USD' and l.reportperiod=z.reportperiod and (not z.alert or (z.q4='ALIGNED' and z.risk='REVIEW' and z.dimension='ARQ' and l.form='10-K'))
        and l.received_from<=k.cutoff and z.modeled_utc::timestamptz<=k.cutoff""")
    check(q("select count(*),count(distinct idx),count(distinct(d,sid)) from legs").fetchall()==[(30,11,9)],'legs')
    check(q("""select count(*),count(distinct idx) from legs where alert""").fetchall()==[(7,2)],'Q4 warnings')
    check(q("""select count(*) from history w join hit9 h on h.sid=w.security_id and h.d=w.d
        where w.route='ARQ' and w.annual_gp+w.current_gp-w.comparative_gp=w.original and not w.leg_conflict
         and w.prior_time<h.cutoff and w.now_time<h.cutoff and w.fy_time<h.cutoff""").fetchall()==[(7,)],'annual plus interim')
    with ZipFile(PACKAGE) as z:
        for c, in q('select distinct cik from legs').fetchall():
            orig={r[0]:r for r in filings(z,c,'10-')}
            for a,form,day,end,ts in q('select distinct accession,form,filed,leg_end,received_from from legs where cik=?',[c]).fetchall():
                r=orig[a]
                check((r[1],r[3],r[4],datetime.fromisoformat(r[5].replace('Z','+00:00')))==(form,day,end,ts),a)
    lines=['日期 代码 永久号 截止日期 报告期 口径 毛利美元 资产美元 毛利名次 等权名次 时点内依据 后续另列 原报归属 资格'.split()]
    for d,t,s,cut,r,route,ratio,c,amount,asset,rank,j,reported,identity,legcount in q("""select d,ticker_hint,sid,cutoff,reportperiod,route,exact,cik,
            sum(amount),arg_max(assets,leg),g_rank,eq_rank,reported,acc,count(*) from legs
            where scope_status='LINKED' and reported=original group by all order by d""").fetchall():
        check(legcount==(1 if route=='ARY' else 4) and reported==amount and Fraction(amount,asset)==Fraction(ratio),'exact')
        before=[];after=[]
        for a,v in refs.items():
            if v['ticker']!=t or not v['positions']:continue
            check(v['cik']==c,'issuer')
            (before if datetime.fromisoformat(v['accepted'].replace('Z','+00:00'))<=cut else after).append(a)
        check(identity in before,'timing')
        if t=='MSON':
            check('0001213900-19-022379' in before and (amount,asset)==(27280152,29951299),'MSON')
            note='原年报及重组后季报比较列相符，分子分母均为重组前口径'
        elif t=='FCFS':
            check('0001193125-21-359396' in before,'FCFS')
            note='继任发行人已受理，四季均在收购前。'+('已有年报列示合并日' if '0000840489-22-000035' in before else '后出年报未引用')
        else:
            check('0000950170-22-015058' in before,'ADTN')
            note='季报明确前身，四季均在合并前。'+('已有会计收购方说明' if '0000950170-22-023803' in before else '后出季报未引用')
        lines.append([d,t,s,cut.isoformat(),r,route,amount,asset,rank,j,','.join(sorted(before)),','.join(sorted(after)),note,'C 诊断，不证明实际收件'+('，保留Q4警报' if route=='ARQ' else '')])
    check(len(lines)==10,'accounting')
    csvfile(tmp/'九条财报归属.csv',lines)
    csvfile(tmp/'申报定位.csv',[['代码','申报号','表单','受理UTC','原件','核验定位数'],*[
       [v['ticker'],a,v['form'],v['accepted'],'https://www.sec.gov/Archives/edgar/data/'+v['rel'],len(v['positions'])] for a,v in refs.items()]])
    q("copy (select * from legs order by d,leg) to ? (format parquet,compression zstd)",[str(tmp/'财报组成.parquet')])
    return dict(program=sha(CODE),pins=pins,refs=refs,observations=9,legs=30,distinct_ids=11,formal=False,returns_read=False,
         scope='九条来源归属和算术可追溯。保持原值。季度分支两项Q4警报保留。原报范围与主体在重组前后可比性、当时公开及交付未据此通过，后续申报和修订不回填。')

if __name__=='__main__':
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=DEST) as td:
        guard(TARGET)
        tmp=Path(td)/'stage'
        tmp.mkdir()
        doc=run(db,tmp)
        doc['files']={p.name:sha(p) for p in tmp.iterdir()}
        write(tmp/REVIEW.name,doc)
        if not TARGET.exists():tmp.rename(TARGET)
        check(read(REVIEW)==doc and all(sha(TARGET/k)==v for k,v in doc['files'].items()),'persist')
        record('05',REVIEW)
        print(REVIEW,sha(REVIEW))
