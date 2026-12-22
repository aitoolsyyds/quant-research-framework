"""Retrieve clause positions, never calculate realized payments or label returns."""
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import Counter,defaultdict
from decimal import Decimal,InvalidOperation
import re
from center import M,check,read,sha,guard,write,external_output_lock
from normalize import connect
from trial_v32 import record,task_check,csvfile
from terminal_links_v32 import EVENTS,OUT as ARC,REPORT as INDEX
from terminal_docs_v32 import RAW,verify_doc,DIGEST,work,REPORT as INPUT
from verify_terminal_links_v32 import REPORT as SAMPLE
from label_evidence_v32 import PINS
from settlement_terms import norm,clean,Text
from research_gp_packages import persist

SCRIPT=Path(__file__).resolve()
OUT=ARC/('条款定位-'+sha(SCRIPT)[:12])
REPORT=OUT/'定位复核.json'
FLAGS={
 'contingent':r'\b(?:contingent value rights?|cvrs?|earn[- ]?out)\b',
 'proration':r'\b(?:pro[- ]?ration|pro[- ]?rated|cash election|stock election|non[- ]?electing)\b',
 'fractional':r'\b(?:fractional shares?|cash in lieu)\b',
 'additional':r'\b(?:special dividend|additional consideration|additional cash payment|escrow amount)\b',
 'liquidation':r'\b(?:chapter 11|liquidation plan|liquidating trust)\b',
 'asset_sale':r'\b(?:asset purchase agreement|sale of assets|asset sale)\b',
 'depositary':r'\b(?:depositary shares?|depositary receipts?)\b'}
NUMBER=r'(?<![0-9.,])([0-9]+(?:,[0-9]{3})*(?:\.[0-9]+)?)(?![0-9]|[.,][0-9])'
CASH=re.compile(r'\$\s*'+NUMBER)
STOCK=re.compile(NUMBER+r'\s+(?:of\s+(?:a|one)\s+)?(?:shares?|ordinary shares?|common shares?)\b')
STATED_CASH=re.compile(r'(?:per (?:company |common |ordinary )?share|in cash|cash (?:amount|consideration)|offer price|merger consideration|right to receive)')
STATED_STOCK=re.compile(r'(?:exchange ratio|converted into|right to receive|for each|merger consideration|consideration per share)')
def compact(s):
    return norm(s).replace('\u00ad','').replace('\u200b','')
def parse(t):
    result=defaultdict(list)
    for k,regex,context in [('cash',CASH,STATED_CASH),('stock',STOCK,STATED_STOCK)]:
        for hit in regex.finditer(t):
            x=Decimal(hit.group(1).replace(',',''))
            if x<=0:continue
            l=hit.start()
            near=t[max(0,l-120):hit.end()+95]
            if context.search(near):
                result[k,x].append(l)
    return result

def check_docs(db,docs):
    q=db.execute
    check(sha(INDEX)==DIGEST and sha(EVENTS)==PINS[EVENTS],'inputs')
    for name,table in [('前20末日映射','seats'),('公司行动','events0'),('同档候选','pairs')]:
        p=ARC/(name+'.parquet')
        check(sha(p)==read(INDEX)['files'][p.name],name)
        db.read_parquet(str(p)).create_view(table)
    check(all(sha(Path(p))==h for p,h in read(EVENTS)['files'].items()),'D007')
    db.read_parquet(list(read(EVENTS)['files']),hive_partitioning=False).create_view('raw')
    check(not q("""select 1 from pairs join 证券末日 using(sid,last_d,cik) where seats>0
        and registry_ok and vintage='BOTH' and doc='' limit 1""").fetchall(),'linked documents')
    parts=q("""select sid,ticker,date,action,value,contraticker from raw join 证券末日 using(ticker)
        where abs(date_diff('day',last_d,date::date))<=7 and seats>0 and action in
        ('acquisitioncash','acquisitionstock','acquisitionelectcash','acquisitionelectstock')
        order by all""").fetchall()
    legs=defaultdict(list)
    for sid,t,day,kind,val,contra in parts:legs[sid].append((day,kind,val,contra))
    check(sum(map(len,legs.values()))==len(parts),'legs')
    links=defaultdict(list)
    for sid,cik,acc,doc in q("""select sid,cik,acc,doc from 表单核对 join 证券末日 using(cik,sid,last_d)
         where seats>0 and vintage='BOTH' and list_contains(string_split(items,','),'2.01')""").fetchall():
        links[str(int(cik))+'/'+acc.replace('-','')+'/'+doc].append(sid)
    check(set(links)==set(docs),'coverage')
    rows=[];files={};flags=Counter();states=Counter()
    for rel in sorted(docs):
        expected=sorted(set(r[0] for r in docs[rel]))
        check(expected==sorted(set(links[rel])),'issuer link')
        path=RAW/rel
        item=verify_doc(rel)
        content=path.read_text(errors='replace')
        alt=Text();alt.feed(content);alt.close()
        t1=compact(clean(content));t2=compact(' '.join(alt.items))
        z1,z2=parse(t1),parse(t2)
        alerts=[k for k,p in FLAGS.items() if re.search(p,t1) or re.search(p,t2)]
        flags.update(alerts)
        files[rel]=dict(**item,flags=alerts)
        for sid in expected:
            acc,={r[1] for r in docs[rel] if r[0]==sid}
            for d,k,v,c in legs.get(sid,[(None,None,None,None)]):
                first=second=None
                if k is None:state='NO_LEG'
                else:
                    kind='cash' if k.endswith('cash') else 'stock'
                    try:num=Decimal(v)
                    except (InvalidOperation,TypeError):num=None
                    if num is None or not num.is_finite() or num<=0:state='NO_VALID_AMOUNT'
                    else:
                        one=z1.get((kind,num),[])
                        two=z2.get((kind,num),[])
                        first=one[0] if one else None
                        second=two[0] if two else None
                        state='TOKEN_BOTH' if one and two else 'TEXT_VARIANT' if one or two else 'REVIEW_NUMERIC_CONTEXT'
                states[state]+=1
                rows.append([sid,acc,rel,d,k,v,c,first,second,state,','.join(alerts)])
    db.execute("""create temp table results(sid bigint,acc varchar,rel varchar,event_day date,leg varchar,
        vendor_value varchar,counterparty_hint varchar,first_pos int,second_pos int,evidence varchar,flags varchar)""")
    db.execute('insert into results select '+','.join(['unnest(?)']*len(rows[0])),[list(c) for c in zip(*rows,strict=True)])
    q("""create temp table issues as with documents as (select sid,count(distinct acc) n_docs,
        count(*) filter(where evidence='TOKEN_BOTH') hits,count(*) filter(where evidence<>'TOKEN_BOTH') gaps,
        string_agg(distinct flags,';' order by flags) warnings from results group by sid)
        select t.*,coalesce(n_docs,0) docs,coalesce(hits,0) hits,coalesce(gaps,0) gaps,warnings,
          case when report_after is not null or other_venue_or_code then 'TRACE_CONTINUITY'
               when distress then 'TRACE_LIQUIDATION'
               when clause is not null then 'REVIEW_EXISTING_CONTRACT'
               when n_docs is null then 'NO_201_CHECK_OTHER_SOURCES'
               when gaps>0 then 'OPEN_FILING_AND_LEGS'
               when warnings<>'' then 'REVIEW_SPECIAL_TERMS'
               else 'VERIFY_CONTRACT_AND_PAYMENT' end next_check
        from 证券末日 t left join documents using(sid) where seats>0""")
    check(q("""select count(*),count(distinct sid),sum(seats),sum(priority),countif(docs>0),
          sum(priority) filter(where docs>0),countif(eligible or paid_verified) from issues""").fetchall()==
          [(450,450,4670,3982,259,1933,0)],'all priorities')
    check(q('select count(distinct rel) from results').fetchall()==[(261,)],'filings')
    return files,dict(flags),dict(states)

def verify_examples(db,files):
    check(sha(SAMPLE)=='582fceddb03e698a89c7ac4b64558d20e73dafe3cad53b4d6dbb6d28f71fd43c','clause sample')
    doc=read(SAMPLE)
    check(not doc['eligible'] and doc['payments_verified']==0,'terms')
    for r in doc['rows']:
        item=files[r['relative']]
        check(all(item[k]==v for k,v in r['source'].items()),'sample source')
        check(db.execute("""select count(*) from results where sid=? and acc=? and evidence='TOKEN_BOTH'
          and leg=? and vendor_value::decimal(30,12)=?::decimal(30,12)""",[r['sid'],r['accession'],'acquisition'+r['kind'],
             r['base']]).fetchall()==[(1,)],'manual clause')
        if r['ticker']=='AVDL':check('contingent' in item['flags'],'conditional')
    # A matching number is only a locator. It never certifies the entitlement.
    check(('cash',Decimal('21')) not in parse('shares were converted into the right to receive $21.07 in cash'),'prefix')
    check(('cash',Decimal('21')) not in parse('the right to receive 21 shares of common stock'),'unit')
    check(('cash',Decimal('1.5')) not in parse('cash consideration $11.50 per share'),'suffix')
    check(('stock',Decimal('0.818')) in parse('exchange ratio equal to 0.818 shares of new common stock'),'stock')
    check(('cash',Decimal('21')) in parse('merger consideration of $21.00 in cash'),'cash')

def run():
    with external_output_lock(M/'V3.2.lock'),connect() as db:
        task_check()
        guard(OUT,3<<30)
        docs=work(db)
        check(sha(INPUT)=='9bf44ea3f4605b922a24da2ad77e7c5791ef1f08a21382004e9155363af8b488','receipt')
        inp=read(INPUT)
        check(inp['queue']==docs and inp['index']==DIGEST and not inp['returns_read'] and not inp['missing'],'raw receipt')
        files,flags,states=check_docs(db,docs)
        check({k:{a:b for a,b in r.items() if a!='flags'} for k,r in files.items()}==inp['files'],'raw documents')
        verify_examples(db,files)
        q=db.execute
        groups=[list(r) for r in q("""select next_check,count(*),sum(priority),sum(seats) from issues group by 1 order by 1""").fetchall()]
        cnt=q("""select countif(docs>0 and gaps=0),countif(docs>0 and gaps>0),countif(docs=0),sum(priority)
                 filter(where docs>0 and gaps=0) from issues""").fetchall()[0]
        priority=q("""select ticker,sid,last_d,priority,seats,docs,hits,gaps,warnings,report_after,next_check from issues
                       order by priority desc,seats desc,sid""").fetchall()
        with TemporaryDirectory(dir=ARC) as tmp:
            tmp=Path(tmp)
            h=persist(db,tmp,[('原件条款定位','results','sid,acc,leg,vendor_value,counterparty_hint'),('处置范围','issues','sid')])
            csvfile(tmp/'核对顺序.csv',[['主档代码线索','永久号','最后报价日','期内终止窗口','前20窗口','原件数','两种解析命中','未命中或缺条款',
                   '特殊词线索','后续报送线索','下一项核实']]+priority)
            h['核对顺序.csv']=sha(tmp/'核对顺序.csv')
            body=dict(version=sha(SCRIPT),index=DIGEST,source=sha(INPUT),sample=sha(SAMPLE),files=h,
              flags=flags,rows=states,groups=groups,counts=list(cnt),coverage=files,eligible=False,returns_read=False,verified_payments=0,
              scope='按同一证券的2.01申报定位金额或换股数字。两种解析读取同一原件，不是独立支付凭证。TOKEN_BOTH只说明数字和附近关键词能够定位，命中及未命中均需核对证券类别、对价与支付。未推算收益或修正数据。')
            if not OUT.exists():
                write(tmp/REPORT.name,body)
                tmp.rename(OUT)
            else:
                for name,t in [('原件条款定位','results'),('处置范围','issues')]:
                    f=OUT/(name+'.parquet')
                    db.read_parquet(str(f)).create_view('replay0',replace=True)
                    for x,y in [(t,'replay0'),('replay0',t)]:
                        check(not q(f'select * from {x} except all select * from {y} limit 1').fetchall(),'replay')
                    h[f.name]=sha(f)
        check(read(REPORT)==body and all(sha(OUT/k)==v for k,v in h.items()),'readback')
        record('04',REPORT)
        print(REPORT,sha(REPORT),groups,cnt,flags,states)
if __name__=='__main__':run()
