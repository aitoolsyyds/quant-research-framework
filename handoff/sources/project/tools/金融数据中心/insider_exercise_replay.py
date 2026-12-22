"""Raw-to-raw check of exercise-price screening. Keep vendor keys distinct from SEC transaction keys."""
import csv,io,zipfile,tempfile
from decimal import Decimal
from collections import Counter,defaultdict
from pathlib import Path
from contextlib import ExitStack
from center import check,read,guard,sha,M,V,external_output_lock
from evidence import acquisition,save_new
from governance import PLAN,RULE,SNAP
from normalize import connect
from insider_exercise_prices import OUT,RESULT,REPORT,PK
from insider_sources import ROOT as Z
SCRIPT=Path(__file__)
PROOF=OUT/('双原包复核-'+sha(SCRIPT)[:16]+'.json')
def vendor(tmp,years):
    cfg=read(SNAP)['insiders'];p=Path(cfg['path']);meta=acquisition()['tables']['insiders']
    check(sha(p)==meta['sha256'],'D009')
    counts=Counter()
    with ExitStack() as stack,zipfile.ZipFile(p) as z:
        writers={yr:csv.writer(stack.enter_context((tmp/(yr+'.csv')).open('x',newline=''))) for yr in years}
        with z.open(z.namelist()[0]) as f:
            rows=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),strict=True)
            fields=next(rows);check(fields==cfg['fields'],'D009字段')
            take=[fields.index(n) for n in PK.split(',')+['securityadcode','transactioncode','transactionpricepershare','priceexercisable']]
            check(take[5]==9,'交易分类')
            for n,row in enumerate(rows,1):
                if n%2000000==0:guard(tmp,4<<30)
                if len(row)!=len(fields):raise ValueError(('字段',n))
                if row[9] in ('DA','DD'):
                    writers[row[1][:4]].writerow([row[i] for i in take]);counts[row[9]]+=1
    check(n==meta['rows'] and sum(counts.values())==2318190,'完整性')
    return dict(scanned=n,supplier=meta['sha256'],counts=dict(counts))
def sec(q,r):
    p=Z/(q+'.zip');check(sha(p)==r['archives'][q],'季度原包')
    lookup={}
    with zipfile.ZipFile(p) as z:
        name,=[n for n in z.namelist() if Path(n).name.upper()=='DERIV_TRANS.TSV']
        with z.open(name) as f:
            it=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
            names=next(it);cols=[names.index(k) for k in ['ACCESSION_NUMBER','DERIV_TRANS_SK','TRANS_PRICEPERSHARE',
              'CONV_EXERCISE_PRICE','TRANS_CODE','TRANS_ACQUIRED_DISP_CD','TRANS_DATE','TRANS_PRICEPERSHARE_FN','CONV_EXERCISE_PRICE_FN']]
            for row in it:
                if not row:continue
                a,k,price,exercise,code,direction,day,pnote,enote=[row[i] for i in cols]
                if (a,k) in lookup:raise ValueError('原始主键')
                lookup[a,k]=price,exercise,code,direction,day,pnote,enote
    return lookup
def verify(db,tmp,yr,expected,source):
    receipt=OUT/yr/'分区.json';file=OUT/yr/'价格分层.parquet'
    check(sha(receipt)==expected and sha(file)==read(receipt)['sha256'],'年报')
    db.read_parquet(str(file)).create_view('prior',replace=True)
    names=PK+',kind,tcode,vendor_price,vendor_exercise'
    cols=','.join("'"+n+"':'VARCHAR'" for n in names.split(','))
    db.execute("create or replace temp table source_rows as select * from read_csv(?,header=false,delim=',',columns={"+cols+
      "},auto_detect=false,strict_mode=true,quote='\"',escape='\"',nullstr='__FC_NONE_52__')",[str(tmp/(yr+'.csv'))])
    for a,b in [('source_rows','prior'),('prior','source_rows')]:
        check(not db.sql(f'select {names} from {a} except all select {names} from {b} limit 1').fetchall(),'D009 值差异')
    check(db.sql('select count(*) from prior where eligible or located<>(acc is not null)').fetchall()==[(0,)],'资格')
    rows=db.sql("""select q,acc,sk,price,exercise,kind,tcode,vendor_price,vendor_exercise,flags,reason,reporter,date_check,date
                   from prior where located order by q""").fetchall()
    totals=Counter();seen=defaultdict(list);last=None
    for q,acc,sk,sp,se,kind,code,vp,ve,flags,reason,owner,daystatus,day in rows:
        if q!=last:
            guard(tmp,4<<30);lookup=sec(q,source);last=q
        p,k,c,d,t,pnote,enote=lookup[acc,sk]
        if not (p==sp and k==se and c==code and 'D'+d==kind):raise ValueError('SEC 原字段不符 '+acc)
        seen[q,acc,sk].append(owner)
        price,exercise,observed,option=[Decimal(x) if x else None for x in (p,k,vp,ve)]
        hit=not flags and None not in (price,exercise,observed) and price!=exercise==observed
        if hit!=(reason=='EXERCISE_EXACT'):raise ValueError('价格分层不符 '+acc)
        totals['linked']+=1
        if hit:
            totals['distinct_price_matches']+=1
            totals['reported_zero']+=price==0
            totals['vendor_exercise_equals']+=option==exercise
            totals['same_date_flag']+=daystatus=='EXACT'
            totals['transaction_price_note']+=bool(pnote)
            totals['exercise_price_note']+=bool(enote)
            totals['any_price_note']+=bool(pnote or enote)
            totals['single_report_key']+=len(seen[q,acc,sk])==1
    totals['source_keys']=len(seen)
    shared=[dict(sec=list(k),reporters=sorted(v)) for k,v in seen.items() if len(v)>1]
    return dict(totals),sorted(shared,key=lambda x:x['sec'])
def run():
    guard(OUT,4<<30);a=read(RESULT)
    check(sha(RESULT)=='b6b487bd7a1096a2f0e6d59bb9bce4c522a6e17c480954eec2fb2f278bde746d'
        and sha(REPORT)=='ed0acef87da09c46e2b1f509cedebd3eac3d3d1ffa5cf45e88dc4292ee3ee3e4','绑定')
    c=Counter();shared=[];parts={}
    with connect() as db,tempfile.TemporaryDirectory(dir=OUT) as d:
        tmp=Path(d);raw=vendor(tmp,a['parts'])
        print(raw['counts'],flush=True)
        for yr,h in sorted(a['parts'].items()):
            parts[yr],collisions=verify(db,tmp,yr,h,read(REPORT))
            shared.extend(collisions);c.update(parts[yr])
            if len(parts)%5==0:print(yr,c['linked'],flush=True)
    check(c['linked']==a['metrics']['located'] and c['distinct_price_matches']==a['counts']['EXERCISE_EXACT'] and
          c['reported_zero']==a['metrics']['zero_trade'] and c['vendor_exercise_equals']==a['metrics']['exercise_vendor_also'] and
          c['source_keys']+sum(len(x['reporters'])-1 for x in shared)==c['linked'],'总计')
    print(save_new(PROOF,dict(plan=sha(PLAN),version=RULE,snapshot=V,source=sha(RESULT),program=sha(SCRIPT),
       raw=raw,annual=parts,counts=dict(c),shared=shared,eligible=False,applied=0,
       limits='逐原包核对两边金额、交易编码及方向。复用原始匹配键，不能据此断定交易身份、实际归属、币种或差异原因。')),c)
if __name__=='__main__':
    with external_output_lock(M/'内部人全列复验.lock'):run()
