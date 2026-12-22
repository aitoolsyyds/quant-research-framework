"""Independent boundary and original-text checks. No investment signals or proceeds."""
from pathlib import Path
from datetime import date
from decimal import Decimal
from html import unescape
from tempfile import TemporaryDirectory
import re
from center import M,check,read,sha,guard,write,external_output_lock
from normalize import connect
from trial_v32 import record,task_check,csvfile
from terminal_links_v32 import CASE,VERIFIED,FROM,EVENTS,BRANCH,OUT as ARC,REPORT as INDEX
from terminal_docs_v32 import RAW,verify_doc,DIGEST
from label_evidence_v32 import PINS
from settlement_terms import norm,clean,Text

SCRIPT=Path(__file__).resolve()
OUT=ARC/('复验-'+sha(SCRIPT)[:12])
REPORT=OUT/'原件与边界核对.json'
# Each row identifies one issuer filing and one base contract leg. Never a payment record.
SPEC={
'CLCT':('0001493152-21-002878','2021-02-08','cash','92.00',['the merger was consummated','increased the offer price to $92.00 per share','right to receive cash in an amount equal to the offer price']),
'CBMX':('0001193125-17-343256','2017-11-14','stock','0.8692',['merger sub was merged with and into the company','company common stock was cancelled','right to receive 0.8692 shares of invitae common stock']),
'HBP':('0001193125-22-138030','2022-05-03','cash','10.70',['completed its merger with merger sub','$10.70 per share, net to each holder in cash','right to receive an amount equal to the offer price']),
'AVDL':('0001104659-26-013880','2026-02-12','cash','21.00',['completed the transactions contemplated','$21.00 in cash','for each avadel share','one non-transferable contingent value right','potential additional cash payment of $1.50','achievement of the milestone']),
'SONC':('0000947871-18-000950','2018-12-07','cash','43.50',['merged with and into sonic corp','each share of common stock','right to receive $43.50 in cash']),
'MXPT':('0001611231-17-000121','2017-10-10','cash','13.86',['parent and purchaser consummated the merger','purchase price of $13.86 per share','right to receive the offer price']),
'ARUN':('0001193125-15-192854','2015-05-18','cash','24.67',['completed its previously announced acquisition of aruba','each share of common stock','right to receive $24.67 in cash']),
'SYNC':('0001193125-21-103408','2021-04-01','cash','2.20',['parent and purchaser effected the merger','$2.20, net to the seller thereof in cash','right to receive an amount in cash equal to the offer price']),
'MOBL':('0001140361-20-027005','2020-12-01','cash','7.05',['merger became effective on december 1, 2020','right to receive cash in the amount equal to $7.05']),
'ELNK':('0001104659-17-012010','2017-02-27','stock','0.818',['closing on february 27, 2017','for each share of earthlink common stock','0.818 shares','of windstream common stock','no fractional shares']),
'HMHC':('0001193125-22-098302','2022-04-07','cash','21.00',['consummation of the offer on april 7, 2022','the purchaser was merged with and into the company','$21.00 per share of common stock','right to receive an amount in cash equal to the offer price']),
'MERU':('0001193125-15-248058','2015-07-08','cash','1.63',['completed its acquisition of the company by consummating the merger','meru common stock','$1.63 per share','right to receive cash in an amount equal to the offer price'])}

def digest_inputs(db):
    check(sha(INDEX)==DIGEST and sha(EVENTS)==PINS[EVENTS] and sha(CASE)==PINS[CASE],'inputs')
    receipt=read(INDEX)
    check(not receipt['eligible'] and not receipt['returns_read'] and receipt['paid_verified']==0,'scope')
    for name,h in receipt['files'].items():check(sha(ARC/name)==h,'evidence')
    for name,alias in [('证券末日','issue'),('同档候选','matches0'),('原缺口映射','linked'),
                        ('前20末日映射','seats0'),('交易所原件','xmls')]:
        db.read_parquet(str(ARC/(name+'.parquet'))).create_view(alias)
    acts=read(EVENTS)['files']
    check(all(sha(Path(k))==h for k,h in acts.items()),'D007')
    db.read_parquet(list(acts),hive_partitioning=False).create_view('acts')
    p=CASE.parent/'逐股缺口.parquet'
    check(sha(p)==read(CASE)['files'][p.name] and sha(VERIFIED)==receipt['pins'][str(VERIFIED)],'missing evidence')
    db.read_parquet(str(p)).create_view('original')
    db.read_parquet([str(FROM/y/'前20核对.parquet') for y in read(VERIFIED)['parts']]).create_view('b')
    check(all(sha(FROM/y/'前20核对.parquet')==receipt['pins'][str(FROM/y/'前20核对.parquet')] for y in read(VERIFIED)['parts']),'seats')
    return receipt

def anchors(db):
    q=db.execute
    rows=[]
    for ticker,(acc,day,kind,base,markers) in SPEC.items():
        x,=q("""select distinct sid,last_d,cik,doc,priority,seats,accepted from matches0 join issue using(sid,last_d,cik)
           where ticker=? and acc=? and clear_hint""",[ticker,acc]).fetchall()
        sid,d,cik,doc,n,seats,accepted=x
        rel=str(int(cik))+'/'+acc.replace('-','')+'/'+doc
        file=verify_doc(rel)
        raw=(RAW/rel).read_text(errors='replace')
        parser=Text()
        parser.feed(raw)
        parser.close()
        aa=norm(clean(raw))
        bb=norm(' '.join(parser.items))
        proof=[]
        for token in [date.fromisoformat(day).strftime('%B %-d, %Y').lower()]+markers:
            check(token in aa and token in bb,ticker+' '+token)
            proof.append([aa.index(token),bb.index(token),len(token)])
        check(any(base in x for x in markers),'base')
        legs=q("""select date,value,contraticker from acts where ticker=? and action=?
               and abs(date_diff('day',date::date,?::date))<=7 order by all""",[ticker,'acquisition'+kind,d]).fetchall()
        values=[l for l in legs if l[1] and Decimal(l[1])==Decimal(base)]
        status='BASE_NUMBER_MATCH' if len(values)==len(legs)==1 else 'AMOUNT_REVIEW'
        extra={'AVDL':'CVR 条件满足才可能另付 1.50 美元','ELNK':'核查换入股及零股处置','CBMX':'核查换入股、股类和零股处置'}.get(ticker,'核查除外股份、预扣、实际付款及日期')
        rows.append(dict(ticker=ticker,sid=sid,last_quote=str(d),accession=acc,relative=rel,source=file,
            received=accepted,filing_event_day=day,kind=kind,base=base,unit='USD/share' if kind=='cash' else 'shares/share',
            supplier=[list(l) for l in legs],comparison=status,markers=markers,positions=proof,priority=n,seats=seats,
            unresolved=extra,payment=None,eligible=False))
    return rows

def independent(db):
    r=digest_inputs(db)
    q=db.execute
    # Rebuild missing keys from the original security-date set, not from event counts.
    q("""create temp view boundaries as select sid,signal_day,freq,horizon,entry_key,exit_key,start_d,stop_d,last_d,
        case when stop_d is null then 'NO_CALENDAR' when last_d is null then 'NO_MASTER'
        when date_diff('day',start_d,last_d)<0 then 'ENTRY_AFTER_LAST'
        when date_diff('day',start_d,last_d)=0 then 'ENTRY_AT_LAST'
        when last_d<stop_d then 'END_DURING_WINDOW' else 'CONFLICT' end stage from original""")
    cols='sid,signal_day,freq,horizon,entry_key,exit_key,start_d,stop_d,last_d,stage'
    top='signal_day,branch,pos,sid,freq,horizon,start_d,stop_d,stage'
    q("""create temp view expected as select signal_day,branch,pos,sid,freq,horizon,start_d,b.stop_d,stage from boundaries
       join b using(sid,signal_day,freq,horizon,start_d,entry_key,exit_key)""")
    for u,v,k in [('boundaries','linked',cols),('expected','seats0',top)]:
        for x,y in [(u,v),(v,u)]:
            check(not q(f'select {k} from {x} except all select {k} from {y} limit 1').fetchall(),'window replay')
    check(not q("""select 1 from seats0 where eligible or resolved or
            (stage='ENTRY_AFTER_LAST' and entry_key='ONE_KEY') or
            (stage='END_DURING_WINDOW' and n_end_event<1) or
            (stage='ENTRY_AT_LAST' and mask1&4=0) limit 1""").fetchall(),'boundary')
    check(not q("""select 1 from issue i left join acts a on a.ticker=i.ticker and a.date=i.last_d::varchar
        and a.action='delisted' where a.ticker is null or i.paid_verified or i.eligible limit 1""").fetchall(),'source')
    check(not q("""select 1 from issue i join (select sid,count(*) affected,count(*) filter(where stage='END_DURING_WINDOW') held
        from seats0 where stage<>'NO_CALENDAR' group by sid) s using(sid) where i.seats<>s.affected or i.priority<>s.held""").fetchall(),'counts')
    unique=q("""select distinct accession,source,source_sha256,issuer_cik,issuer_file_number,class_text
        from xmls order by 1""").fetchall()
    check(len(unique)==r['notices'],'notices')
    for acc,src,h,cik,num,name in unique:
        path=BRANCH/src
        check(path.stem==acc and sha(path)==h,'xml')
        def grab(k,txt):
            raw,=re.findall('<'+k+'>(.*?)</'+k+'>',txt,re.S)
            return ' '.join(unescape(raw).split())
        raw=path.read_text()
        body=grab('issuer',raw)
        check(grab('cik',body)==cik and grab('fileNumber',body)==num and
          grab('descriptionClassSecurity',raw)==' '.join(name.split()),'issuer or title')
    db.read_parquet(str(ARC/'表单核对.parquet')).create_view('filings')
    q("""create temp view rebuilt as select n.sid,f.acc,n.accession from xmls n
       join filings f on n.sid=f.sid and f.cik=n.issuer_cik and f.num=n.issuer_file_number
       where n.issuer_file_number<>'' and regexp_matches(f.items,'(^|,)2[.]01(,|$)')
       and n.last_d between n.filing_date::date-45 and n.filing_date::date+14
       and n.last_d between f.filed::date-14 and f.filed::date+7""")
    for x,y in [('rebuilt','matches0'),('matches0','rebuilt')]:
        check(not q(f'select sid,acc,accession from {x} except all select sid,acc,accession from {y} limit 1').fetchall(),'pairs')
    check(not q("""select 1 from matches0 where clear_hint and
           (matched_ids<>1 or title_kind<>'SHARE_TITLE' or vintage<>'BOTH' or not registry_ok) limit 1""").fetchall(),'classes')
    examples=anchors(db)
    data=dict(index=DIGEST,notices=len(unique),rows=examples,
         coverage=sum(x['priority'] for x in examples),date_differences=sum(x['filing_event_day']!=x['last_quote'] for x in examples),
         number_agreement=sum(x['comparison']=='BASE_NUMBER_MATCH' for x in examples),
         returns_read=False,eligible=False,payments_verified=0,
         scope='对原名单重算日期边界。按前20期内终止窗口数优先复核同档候选的12份申报。仅对基础数字，日期与付款分开。合同条件、除外股份、证券身份、公司行动、汇率和支付仍需独立依据。')
    return data

def run():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,3<<30)
        data=independent(db)
        data['program']=sha(SCRIPT)
        with TemporaryDirectory(dir=ARC) as td:
            dest=Path(td)
            f=dest/'原件基础条款.csv'
            header=['主档代码线索','永久号','申报号','期内终止窗口','最后报价日','原件交易日','基础条款','单位','基础值','核对','仍需核查','原文']
            csvfile(f,[header]+[[r[k] for k in ['ticker','sid','accession','priority','last_quote','filing_event_day',
             'kind','unit','base','comparison','unresolved']]+['https://www.sec.gov/Archives/edgar/data/'+r['relative']] for r in data['rows']])
            data['files']={f.name:sha(f)}
            if not OUT.exists():
                write(dest/REPORT.name,data)
                dest.rename(OUT)
        check(read(REPORT)==data and sha(OUT/f.name)==data['files'][f.name],'replay')
        record('04',REPORT)
        print(REPORT,sha(REPORT),data['notices'],data['coverage'],data['date_differences'],data['number_agreement'])
if __name__=='__main__':run()
