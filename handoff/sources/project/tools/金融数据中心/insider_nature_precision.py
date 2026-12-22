"""Re-identify price observations in the SEC XML independently, then test display precision."""
import zipfile,io,csv
from collections import Counter
from decimal import Decimal,ROUND_HALF_UP
from pathlib import Path
from xml.dom import minidom
from center import M,V,guard,check,read,sha,external_output_lock
from governance import PLAN,RULE
from normalize import connect
from evidence import save_new
from insider_nature_original import RESULT as FIRST,DEST
from insider_nature_source import RESULT as DIRECT
from insider_nature_queue import QUEUE,BIND,RAW,READY
SCRIPT=Path(__file__)
CHECK=DEST/('精度独立复查-'+sha(SCRIPT)[:16]+'.json')
def dec(s):
    return Decimal(s) if s else None
def precision(s,reported,digits):
    if not s or not reported:
        if s:return 'OBSERVATION_EMPTY'
        return 'SOURCE_EMPTY' if reported else 'BOTH_EMPTY'
    v=Decimal(reported);x=Decimal(s)
    if x==v:return 'EXACT'
    unit=Decimal(1).scaleb(-digits)
    if x.quantize(unit,rounding=ROUND_HALF_UP)==v:return 'COMPATIBLE'
    if abs(x-v)==unit/2 and v.quantize(unit)==v:return 'OTHER_HALF'
    return 'UNEXPLAINED'
def leaf(node,path):
    for attr in path.split('/'):
        match=[x for x in node.childNodes if x.nodeType==x.ELEMENT_NODE and x.localName==attr]
        if not match:return ''
        node,=match
    return ''.join(x.data for x in node.childNodes if x.nodeType in (x.TEXT_NODE,x.CDATA_SECTION_NODE)).strip()
def decode(p,acc):
    data=p.read_bytes()
    check(b'<!DOCTYPE' not in data.upper() and b'<!ENTITY' not in data.upper(),'unexpected entity')
    start=data.index(b'<ownershipDocument')
    end=data.index(b'</ownershipDocument>',start)+len(b'</ownershipDocument>')
    doc=minidom.parseString(data[start:end]);d=doc.documentElement
    info=dict(issuer=leaf(d,'issuer/issuerCik'),form=leaf(d,'documentType'),
              owners=[leaf(n,'reportingOwnerId/rptOwnerCik') for n in d.getElementsByTagName('reportingOwner')])
    candidates=[]
    for t,name in [('DERIV_TRANS','derivativeTransaction'),('NONDERIV_TRANS','nonDerivativeTransaction')]:
        for idx,n in enumerate(d.getElementsByTagName(name),1):
            val=lambda field:leaf(n,field+'/value')
            fact=(t,val('securityTitle'),leaf(n,'transactionCoding/transactionCode'),
               val('ownershipNature/directOrIndirectOwnership'),val('transactionAmounts/transactionAcquiredDisposedCode'),
               dec(val('transactionAmounts/transactionShares')),dec(val('postTransactionAmounts/sharesOwnedFollowingTransaction')),
               val('ownershipNature/natureOfOwnership'))
            candidates.append((fact,dict(index=idx,original_price=val('transactionAmounts/transactionPricePerShare'),
                exercise=val('conversionOrExercisePrice'),original_date=val('transactionDate'),
                footnotes=[f.getAttribute('id') for f in n.getElementsByTagName('footnoteId')])))
    doc.unlink()
    return info,candidates
def find(r,info,pool):
    if (info['issuer']!=r['issuer'] or info['form']!=r['form'] or info['owners'].count(r['reporter'])!=1):return []
    k=(r['branch'],r['title'],r['code'],r['directness'],r['kind'][-1],r['qty'],dec(r['balance']),r['vendor_nature'])
    return [v for key,v in pool if key==k]
def fetch_keys():
    check(sha(DIRECT)=='99864b3f89b6e214abcc67623c8345f5e2178f1b3e029a92f6575601d66d618f'
      and read(DIRECT)['queue']==sha(BIND) and read(BIND)['queue']==sha(QUEUE),'源键')
    raw={tuple(x['pk']):x for x in read(DIRECT)['matches'] if x['inspect']}
    with connect() as db:
        cur=db.execute('select * from read_parquet(?) where inspect_xml',[str(QUEUE)])
        labels=[c[0] for c in cur.description];keys={tuple(row[:5]):dict(zip(labels,row)) for row in cur.fetchall()}
    check(set(raw)==set(keys) and len(keys)==819,'主键')
    return raw,keys
def run():
    guard(DEST,4<<30)
    check(precision('0','',2)=='OBSERVATION_EMPTY' and precision('0','0.00',3)=='EXACT' and
        precision('34.2847','34.285',3)=='COMPATIBLE' and precision('12.755','12.75',2)=='OTHER_HALF' and
        precision('12.75','0',2)=='UNEXPLAINED','精度反例')
    raw,keys=fetch_keys()
    a=read(FIRST);check(a['queue']==sha(BIND) and a['source']==sha(READY) and a['plan']==sha(PLAN),'初验绑定')
    result=[];stats=Counter();actions=Counter();groups=Counter()
    for acc,doc in a['docs'].items():
        p=Path(doc['path']);check(sha(p)==doc['digest'],'原始申报')
        info,items=decode(p,acc)
        for e in doc['checks']:
            pk=tuple(e['pk']);r=keys[pk];source=raw[pk];matches=find(r,info,items)
            check(r['acc']==acc and e['source']==source['sec'] and e['vendor']==source['price'] and r['price']==e['quarter'],'来源一致性')
            z=dict(pk=e['pk'],accession=acc,ordinal=source['ordinal'],eligible=False)
            if e['status']!='XML_LOCATED':
                check(len(matches)!=1 or e['status']=='HEADER_DIFFERENCE','原件不一致')
                z['status']='REVIEW'
            else:
                x,=matches
                check(all(x[k]==e[k] for k in x),'原件字段和脚注')
                orig=x['original_price'];vendor=source['price'];q=r['price'];exercise=x['exercise']
                vtest=precision(orig,vendor,3);qtest=precision(orig,q,2)
                same_ex=bool(vendor and exercise and dec(vendor)==dec(exercise) and dec(orig)!=dec(vendor))
                z.update(quarter=qtest,vendor=vtest,exercise_match=same_ex,
                    supplier_exercise_agrees=bool(exercise and source['exercise'] and dec(exercise)==dec(source['exercise'])),
                    missing_footnote=bool(e['unverified_refs']),different_day=not e['same_day'])
                if same_ex:z['status']='CHECK_EXERCISE'
                elif 'UNEXPLAINED' in [qtest,vtest]:z['status']='CHECK_OTHER'
                elif any('EMPTY' in state for state in [qtest,vtest]):z['status']='CHECK_EMPTY'
                elif qtest==vtest=='EXACT':z['status']='EXACT'
                else:z['status']='PRECISION_HYPOTHESIS'
                stats['vendor/'+vtest]+=1;stats['quarter/'+qtest]+=1
                groups[e['previous']+'/'+z['status']]+=1
            result.append(z);actions[z['status']]+=1
    check(len(result)==len({tuple(x['pk']) for x in result})==len(keys) and len(a['docs'])==260,'分母')
    print(save_new(CHECK,dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),xml=sha(FIRST),vendor=sha(DIRECT),
        tests=dict(stats),actions=dict(actions),groups=dict(groups),details=result,eligible=False,applied=0,
        policy='按原件金额测试季度两位、供应商三位小数的可解释性。仅为假设。半分边界另列，原件、零与空值分别保留，行权价不能直接当作每股交易价。')),
        dict(stats),dict(actions),dict(groups))
if __name__=='__main__':
    with external_output_lock(M/'内部人原件价格.lock'):run()
