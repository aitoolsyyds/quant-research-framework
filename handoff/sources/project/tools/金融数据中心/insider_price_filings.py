"""Q17. Rejoin the frozen XML sample to both price columns without matching on dates or prices."""
from collections import Counter,defaultdict
from pathlib import Path
from center import M,V,guard,sha,read,check,external_output_lock
from governance import PLAN,RULE
from normalize import connect
from evidence import save_new
from insider_nature_original import parse,value,number
from insider_nature_precision import decode,find,precision
from insider_price_context_check import PROOF
from insider_price_context import OUT,TASKS,RECEIPT,INDEX,TERMS,RAW,PK,setup,verify,LEDGER,REPORT
from insider_column_replay import DEST as MORE, PROOF as MP
from insider_exercise_prices import scope

SCRIPT=Path(__file__)
RESULT=OUT/('申报双解析-'+sha(SCRIPT)[:16]+'.json')
def select_rows(db):
    guard(OUT,4<<30)
    verify()
    a=read(TASKS)
    check(sha(TASKS)=='7ed79fa5354ef2089bc43bd13056c24b6ad32d10370af75c9e4de538e88bffb3'
        and sha(PROOF)=='969caa3a37527337ba2f3333892aacb29fd642d40b33654e2d62a192ff1aaea1'
        and read(PROOF)['source']==sha(TASKS),'冻结分组')
    cfg=scope()['files']['insiders']
    check(all(sha(Path(k))==v for k,v in cfg.items()),'D009')
    paths=[]
    for yr,digest in a['parts'].items():
        f=OUT/yr/'情形.parquet';m=f.parent/'回执.json'
        check(sha(m)==digest and sha(f)==read(m)['sha256'],'年分区')
        paths.append(str(f))
    setup(db)
    db.read_parquet(paths).create_view('screen')
    db.read_parquet(list(cfg),hive_partitioning=False).create_view('vendor')
    db.execute('create temp table targets as select * from screen where acc in (select unnest(?)) and flags=0 and located',[list(a['files'])])
    quarters=[q for q, in db.sql('select distinct q from targets').fetchall()]
    sets=defaultdict(list)
    indexes=read(LEDGER)['quarters'];extras=read(REPORT)['files'];more=read(MP)['parts']
    for q in quarters:
        m=INDEX/q/'manifest.json';n=TERMS/q/'DERIV_TRANS/核对.json';j=MORE/q/'核对.json'
        check(sha(m)==indexes[q] and sha(n)==extras[q+'/DERIV_TRANS'] and sha(j)==more[q],'季度')
        for label,f,h in [('base',m.parent/'DERIV_TRANS.parquet',read(m)['tables']['DERIV_TRANS']['sha256']),
                          ('terms',n.parent/'补充列.parquet',read(n)['sha256']),
                          ('extra',j.parent/'DERIV_TRANS.parquet',read(j)['details']['DERIV_TRANS']['sha256'])]:
            check(sha(f)==h,'SEC分区')
            sets[label].append(str(f))
    for label,files in sets.items():
        db.read_parquet(files,filename=True).create_view(label+'_raw')
        db.execute(f"""create temp table {label} as select regexp_extract(filename,'/([0-9]{{4}}q[1-4])/',1) q,
          accession_number acc,deriv_trans_sk sk,* exclude(filename,accession_number,deriv_trans_sk)
          from {label}_raw where accession_number in (select acc from targets)""")
    db.execute(f"""create temp table pairs as select t.*,transactiondate vendor_day,transactionvalue vendor_value,
      transactionshares vendor_qty,natureofownership vendor_nature,securitytitle vendor_title,
      security_title title,trans_code code,num(trans_shares) qty,shrs_ownd_folwng_trans balance,
      direct_indirect_ownership directness,asof_day(trans_date) trade_day,nature_of_ownership nature,
      trans_pricepershare_fn tnote,conv_exercise_price_fn enote,trans_total_value sec_total,
      (transactionpricepershare=vendor_price and priceexercisable=vendor_exercise and
      trans_pricepershare=price and conv_exercise_price=exercise and transactioncode=tcode and trans_code=tcode
      and securityadcode=kind and trans_acquired_disp_cd=right(kind,1)
      and abs(num(transactionshares))=num(trans_shares)) coherent
      from targets t join vendor using({PK}) join base using(q,acc,sk)
        join terms using(q,acc,sk) join extra using(q,acc,sk)""")
    check(db.sql(f"""select count(*),count(distinct({PK})),count(distinct(q,acc,sk)),count(distinct acc),
               countif(coherent is not true or eligible) from pairs""").fetchall()==[(532,532,528,131,0)],'对账')
    cur=db.execute(f'select * from pairs order by acc,sk,{PK}')
    names=[c[0] for c in cur.description]
    return [dict(zip(names,row)) for row in cur.fetchall()]

class OwnershipXML:
    """Expose only the single ownership XML. Never parse attached HTML or external entities."""
    def __init__(self,path):
        data=path.read_bytes()
        end=b'</ownershipDocument>'
        check(data.count(b'<ownershipDocument')==data.count(end)==1,'XML数量')
        i=data.index(b'<ownershipDocument');j=data.index(end,i)+len(end)
        self.xml=data[i:j]
        check(b'<!ENTITY' not in self.xml.upper() and b'<!DOCTYPE' not in self.xml.upper(),'禁止XML实体定义')
    def read_bytes(self):
        return self.xml

def match(r,doc,head,info,pool):
    check(info['issuer']==head['issuer']==r['issuer']
          and head['form']==info['form']==r['formtype'] and info['owners']==head['reporters']
          and head['reporters'].count(r['reporter'])==1,'表头')
    # Nature can itself be displaced in the quarterly extract. Require uniqueness WITHOUT it.
    candidates=[]
    for j,n in enumerate(doc.findall('.//derivativeTransaction'),1):
        if (value(n,'transactionCoding/transactionCode')==r['code']
            and value(n,'transactionAmounts/transactionAcquiredDisposedCode/value')==r['kind'][1:]
            and value(n,'ownershipNature/directOrIndirectOwnership/value')==r['directness']
            and number(value(n,'transactionAmounts/transactionShares/value'))==r['qty']
            and number(value(n,'postTransactionAmounts/sharesOwnedFollowingTransaction/value'))==number(r['balance'])
            and value(n,'securityTitle/value')==r['title']):candidates.append((j,n))
    bare=[(k[:-1]+('',),v) for k,v in pool]
    independent=find(dict(r,form=r['formtype'],vendor_nature=''),info,bare)
    check(len(candidates)==len(independent)==1,'需隔离非唯一匹配')
    (idx,node),=candidates
    tx='transactionAmounts/transactionPricePerShare';ex='conversionOrExercisePrice'
    raw=value(node,tx+'/value');exercise=value(node,ex+'/value');day=value(node,'transactionDate/value')
    ids=[f.get('id') for f in node.iter('footnoteId')]
    check(independent[0]==dict(index=idx,original_price=raw,exercise=exercise,original_date=day,footnotes=ids),'双解析')
    nature=value(node,'ownershipNature/natureOfOwnership/value')
    check(nature==next(k[-1] for k,v in pool if k[0]=='DERIV_TRANS' and v['index']==idx),'持有性质')
    refs=Counter(f.get('id') for f in doc.findall('footnotes/footnote') if ''.join(f.itertext()).strip())
    def note(path,field):
        actual=[f.get('id') for f in node.findall(path+'/footnoteId')]
        linked=[s.strip() for s in r[field].split(',') if s.strip()]
        return dict(xml=actual,index=linked,same=Counter(actual)==Counter(linked))
    amount=value(node,'transactionAmounts/transactionTotalValue/value')
    def product(s):
        if s=='' or r['vendor_value']=='':return 'MISSING'
        p=number(s)*abs(number(r['vendor_qty']))
        return 'EQUAL_ABS' if p==abs(number(r['vendor_value'])) else 'OTHER'
    return dict(pk=[r[k] for k in PK.split(',')],key=[r['q'],r['acc'],r['sk']],reporter=r['reporter'],index=idx,
        issuer=r['issuer'],code=r['code'],kind=r['kind'],category=r['category'],prior=r['reason'],state=r['price_state'],
        xml_price=raw,xml_exercise=exercise,sec_price=r['price'],sec_exercise=r['exercise'],vendor_price=r['vendor_price'],
        vendor_exercise=r['vendor_exercise'],xml_day=day,sec_day=r['trade_day'],vendor_day=r['vendor_day'],
        filed_equal=head['original_filed']==r['date'],aligned_day=day==r['trade_day']==r['vendor_day'],aligned_ticker=r['ticker']==head['symbol'],
        transaction_note=note(tx,'tnote'),exercise_note=note(ex,'enote'),footnotes=ids,
        unresolved=sorted(set(k for k in ids if refs[k]!=1)),xml_nature=nature,sec_nature=r['nature'],
        vendor_nature=r['vendor_nature'],nature_equal=nature==r['nature'],vendor_title=r['vendor_title'],xml_title=r['title'],
        qty=r['vendor_qty'],vendor_value=r['vendor_value'],xml_total=amount,sec_total=r['sec_total'],
        product_trade=product(raw),product_exercise=product(exercise),
        index_trade=precision(raw,r['price'],2),index_exercise=precision(exercise,r['exercise'],2),
        vendor_trade=precision(raw,r['vendor_price'],3),vendor_vs_exercise=precision(exercise,r['vendor_price'],3),
        exercise_field=precision(exercise,r['vendor_exercise'],3),provider_known=None,eligible=False,applied=False)
def collect():
    check(sha(RECEIPT)=='ddc79868866d04c3767f55f72ae97084cc2b788ad99f8c0d111a5bd0fa7046ac'
        and read(RECEIPT)['source']==sha(TASKS),'回执绑定')
    with connect() as db:rows=select_rows(db)
    docs={};forward={};reverse={};people=set()
    files=read(TASKS)['files'];receipts=read(RECEIPT)['files']
    check(files.keys()==receipts.keys(),'原件范围')
    for r in rows:
        acc=r['acc']
        if acc not in docs:
            p=RAW/files[acc];rec=p.with_suffix('.txt.json')
            check(sha(p)==receipts[acc]['file']==read(rec)['sha256'] and sha(rec)==receipts[acc]['receipt']
                  and read(rec)['bytes']==p.stat().st_size and read(rec)['url']=='https://www.sec.gov/Archives/edgar/data/'+files[acc],'原件')
            info,pool=decode(OwnershipXML(p),acc);doc,head=parse(p,acc)
            docs[acc]=dict(path=str(p),header=head,xml_rows=len(doc.findall('.//derivativeTransaction')),checks=[])
        item=match(r,doc,head,info,pool)
        key=tuple(item['key']);node=(acc,item['index']);person=(node,item['reporter'])
        check(forward.setdefault(key,node)==node and reverse.setdefault(node,key)==key and person not in people,'双向唯一')
        people.add(person);docs[acc]['checks'].append(item)
    check(len(people)==532 and len(forward)==len(reverse)==528 and docs.keys()==files.keys(),'覆盖')
    return docs

def shape(ordered,field):
    # Diagnose a possible shift only after matching rows independently of this field.
    raw=[item['xml_'+field] for item in ordered]
    tab=[item['sec_'+field] for item in ordered]
    if field in ('price','exercise','total'):
        raw=list(map(number,raw));tab=list(map(number,tab));empty=None
    else:empty=''
    if raw==tab:return 'EXACT'
    populated=[x for x in raw if x!=empty]
    if populated+[empty]*(len(raw)-len(populated))==tab:return 'PACKED_PATTERN_ONLY'
    if Counter(raw)==Counter(tab):return 'SAME_MULTISET'
    return 'OTHER_DIFFERENCE'

def summarize(docs):
    rows=[];keys=[];joint=[]
    for acc,doc in docs.items():
        distinct={}
        for item in doc['checks']:
            rows.append(item)
            idx=item['index']
            if idx in distinct:
                other=distinct[idx]
                check(other['key']==item['key'] and other['reporter']!=item['reporter'],'合报')
                joint.append(item['key'])
            else:distinct[idx]=item
        keys.extend(distinct.values())
        ordered=[distinct[i] for i in sorted(distinct)]
        complete=sorted(distinct)==list(range(1,doc['xml_rows']+1))
        # SK ordering is not used to establish a match. Restrict shape diagnostics to monotone complete files.
        nums=[int(item['key'][-1]) for item in ordered]
        monotone=all(a<b for a,b in zip(nums,nums[1:]))
        doc['profile']={k:shape(ordered,k) if complete and monotone else 'INCOMPLETE_OR_ORDER_UNKNOWN'
                        for k in ('nature','price','exercise','total')}
    check(len(joint)==4 and all(k[1]=='0001181431-10-005240' for k in joint),'多人合报复核')
    def counts(seq,key):return dict(Counter(str(key(r)) for r in seq))
    trade=[r for r in rows if r['category']=='TRADE' and r['prior']=='EXERCISE_EXACT']
    return dict(vendor_rows=len(rows),sec_rows=len(keys),joint=joint,documents=len(docs),
        sec={k:counts(keys,lambda r:r[k]) for k in ('index_trade','index_exercise','nature_equal')},
        vendor={k:counts(rows,lambda r:r[k]) for k in ('vendor_trade','vendor_vs_exercise','exercise_field',
            'filed_equal','aligned_day','aligned_ticker','product_trade','product_exercise')},
        notes={k:counts(keys,lambda r:r[k]['same']) for k in ('transaction_note','exercise_note')},
        missing_note_keys=[r['key'] for r in keys if r['unresolved']],
        profile={k:counts(docs.values(),lambda d:d['profile'][k]) for k in ('nature','price','exercise','total')},
        trade_rows=len(trade),trade_comparison=counts(trade,lambda r:'|'.join(
            r[k] for k in ('state','vendor_trade','vendor_vs_exercise','index_trade'))),
        trade_notes=counts(trade,lambda r:bool(r['transaction_note']['xml'] or r['exercise_note']['xml'])))
def run():
    guard(OUT,4<<30)
    docs=collect()
    stats=summarize(docs)
    result=dict(source=sha(TASKS),receipt=sha(RECEIPT),proof=sha(PROOF),plan=sha(PLAN),version=RULE,
        program=sha(SCRIPT),snapshot=V,summary=stats,docs=docs,eligible=False,applied=0,
        limits=['目的抽查，不据此估计总体错误率。原件与季度表同源。',
                '字段非空值前移只作为待查现象。未用行序、日期、价格或持有性质决定匹配。',
                '精度与绝对金额仅供比较。不推断成交、方向、汇率、单位、脚注意义和供应商可用时点。'])
    print(save_new(RESULT,result),stats)
if __name__=='__main__':
    with external_output_lock(M/'申报原件双解析.lock'):run()
