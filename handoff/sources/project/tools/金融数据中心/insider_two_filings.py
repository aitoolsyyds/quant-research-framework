"""Check selected Form 4s by issuer and owner; an exact filing is not an exact transaction."""
from pathlib import Path
from collections import Counter
from datetime import datetime
from decimal import Decimal
import re,xml.etree.ElementTree as ET
from center import M,read,guard,check,sha,external_output_lock
from governance import PLAN,RULE,V,SNAP
from evidence import save_new
from field_lookup import Review
from insider_term_recount import CHECK
from insider_term_dates import REPORT,OUT,LEDGER,INDEX,setup,connect
from insider_xml import RAW,BASE as IB
from filing_delta_scope import PROOF
SCRIPT=Path(__file__)
DEST=OUT/('两份申报还原-'+sha(SCRIPT)[:16]+'.json')
TARGETS={
 'MNRO':('2008q1','0001209191-08-003448','0001244840','93529fd58036f6a0b1cc954627d0b81c5bb706865efe6d904b011674a51a0aeb'),
 'TJX':('2008q2','0001209191-08-035402','0001411764','dcb0ccdfb06a7d29e0a6a109bce22e08ad331dea26ab989275d1d5b141780574')}
COLUMNS={
 'SECURITY_TITLE':'securityTitle/value','TRANS_FORM_TYPE':'transactionCoding/transactionFormType',
 'TRANS_DATE':'transactionDate/value','DEEMED_EXECUTION_DATE':'deemedExecutionDate/value',
 'TRANS_CODE':'transactionCoding/transactionCode','TRANS_ACQUIRED_DISP_CD':'transactionAmounts/transactionAcquiredDisposedCode/value',
 'TRANS_SHARES':'transactionAmounts/transactionShares/value','TRANS_PRICEPERSHARE':'transactionAmounts/transactionPricePerShare/value',
 'SHRS_OWND_FOLWNG_TRANS':'postTransactionAmounts/sharesOwnedFollowingTransaction/value',
 'DIRECT_INDIRECT_OWNERSHIP':'ownershipNature/directOrIndirectOwnership/value',
 'EXCERCISE_DATE':'exerciseDate/value','EXPIRATION_DATE':'expirationDate/value',
 'CONV_EXERCISE_PRICE':'conversionOrExercisePrice/value','UNDLYNG_SEC_TITLE':'underlyingSecurity/underlyingSecurityTitle/value',
 'UNDLYNG_SEC_SHARES':'underlyingSecurity/underlyingSecurityShares/value',
 'EXCERCISE_DATE_FN':'exerciseDate/footnoteId','EXPIRATION_DATE_FN':'expirationDate/footnoteId'}
def norm(k,s):
    if not s:return ''
    if k.endswith('_DATE'):return datetime.strptime(s,'%d-%b-%Y' if s[2]=='-' else '%Y-%m-%d').date().isoformat()
    if k in ['TRANS_SHARES','TRANS_PRICEPERSHARE','SHRS_OWND_FOLWNG_TRANS','CONV_EXERCISE_PRICE','UNDLYNG_SEC_SHARES']:
        return format(Decimal(s).normalize(),'f')
    return s
def parse(node):
    return tuple(norm(k,','.join(f.attrib['id'] for f in node.findall(path)) if k.endswith('_FN') else node.findtext(path)) for k,path in COLUMNS.items())
def review(db,r,ref):
    sym=r['ticker'];q,k,owner,digest=TARGETS[sym];issue=r['issuer']
    p=RAW/str(int(issue))/k.replace('-','')/(k+'.txt');receipt=p.with_suffix('.txt.json')
    check(sha(p)==digest==read(receipt)['sha256'] and read(receipt)['bytes']==p.stat().st_size,'SEC 原件')
    raw=p.read_bytes();root=ET.fromstring(re.search(rb'<ownershipDocument\b.*?</ownershipDocument>',raw,re.S)[0])
    filed=datetime.strptime(re.search(rb'FILED AS OF DATE:\s*(\d+)',raw)[1].decode(),'%Y%m%d').date().isoformat()
    period=root.findtext('periodOfReport')
    check(root.findtext('issuer/issuerCik')==issue and root.findtext('reportingOwner/reportingOwnerId/rptOwnerCik')==owner
          and root.findtext('documentType')==r['formtype']=='4' and r['date']==filed and k.encode() in raw,'申报身份')
    found=db.execute("""select accession_number,asof_day(filing_date),asof_day(period_of_report),document_type,rptownercik
       from submission join reportingowner using(accession_number) where issuercik=? and
       (rptownercik=? or person_key(rptownername)=person_key(?)) and
       (asof_day(filing_date)=? or (asof_day(period_of_report)=? and document_type like '%/A'))""",
       [issue,owner,r['ownername'],filed,period]).fetchall()
    check(found==[(k,filed,period,'4',owner)],'申报或修订需重核 '+str(found))
    info=read(INDEX/q/'manifest.json')['tables']['DERIV_TRANS'];file=INDEX/q/'DERIV_TRANS.parquet'
    extra=OUT/q/'DERIV_TRANS/补充列.parquet';meta=extra.with_name('核对.json')
    check(sha(file)==info['sha256'] and sha(meta)==read(REPORT)['files'][q+'/DERIV_TRANS'] and sha(extra)==read(meta)['sha256'],'交易来源')
    recs=db.execute('select DERIV_TRANS_SK,'+','.join(COLUMNS)+' from read_parquet(?) a join read_parquet(?) b using(ACCESSION_NUMBER,DERIV_TRANS_SK) where accession_number=?',[str(file),str(extra),k]).fetchall()
    rows={a[0]:tuple(norm(n,s) for n,s in zip(COLUMNS,a[1:],strict=True)) for a in recs}
    xml=[parse(n) for n in root.findall('.//derivativeTransaction')]
    check(len(rows)==len(recs) and Counter(rows.values())==Counter(xml) and len(set(xml))==len(xml),'逐笔原件 '+sym)
    keys={n:r[n] for n in read(SNAP)['insiders']['pk']}
    fields='securityadcode transactioncode transactiondate transactionshares sharesownedfollowingtransaction directorindirect transactionpricepershare securitytitle'.split()
    vendor=ref.resolve('insiders',keys,fields)
    check(all(vendor['fields'][n]['raw']==r[n] for n in fields) and not vendor['eligible'],'供应商旧值')
    parsed={j:dict(zip(COLUMNS,line)) for j,line in rows.items()}
    check(all(Decimal(a['SHRS_OWND_FOLWNG_TRANS'])!=Decimal(r['sharesownedfollowingtransaction']) for a in parsed.values()),'余额')
    if sym=='MNRO':
        check(len(rows)==3 and len({a['EXCERCISE_DATE'] for a in parsed.values()})==3 and
              sum(a['TRANS_DATE']!=a['DEEMED_EXECUTION_DATE'] for a in parsed.values())==1,'交易与视同执行')
        reason='原件三条衍生交易，行权日不同。一条交易日和视同执行日相差一年。零交易股数和五万股余额不能由这些交易认定。'
    else:
        notes={f.get('id'):''.join(f.itertext()).strip() for f in root.findall('footnotes/footnote')}
        check(len(rows)==2 and len({a[:-2] for a in rows.values()})==1 and {a[-2:] for a in rows.values()}=={('F1','F1'),('F2','F2')}
            and notes['F1']!=notes['F2'] and all("Director's retirement" in notes[n] for n in ('F1','F2'))
            and 'Shares vest' not in notes['F1'] and 'Shares vest' in notes['F2'] and 'irrevocable advance election' in notes['F2'],'脚注')
        reason='两条金额相同。F1 约定退休时交付，F2 另列归属条件和不可撤销的提前选择条款。数量和余额均不能与供应商逐笔精确关联，不按数值合并或累计。'
    return dict(accession=k,issuer=issue,reporter=owner,filed=filed,period=period,accepted_raw=re.search(rb'<ACCEPTANCE-DATETIME>(\d+)',raw)[1].decode(),
        path=str(p),sha256=digest,receipt=sha(receipt),source=vendor['source'],pk=keys,provider={n:r[n] for n in fields},
        sec_rows=parsed,footnotes={f.get('id'):''.join(f.itertext()).strip() for f in root.findall('footnotes/footnote')},reason=reason,unit='SEC_DERIVATIVE_TRANSACTION',status='FILING_ONLY',eligible=False,applied=False)
def run():
    guard(OUT,4<<30);cases=IB/'2008/异常.json'
    check(sha(cases)=='6d3724dfbb516a097cc3655e26f2637c671e235a1e6135534a0ea8547f200033' and
      sha(PROOF)=='39e4fb9ab2bc51f771ed68522a39b1e74743d9b1d21755f1441be7257a5f0bac' and sha(CHECK)=='895a9a15b7aacc54fbacc084d1a7d188d4acf672b4a0a614c76997ece92ba55d'
      and read(CHECK)['source']==sha(REPORT) and sha(LEDGER)=='818a8e3300a8b525cb7293e337cb35045f4342a54e465f169840784b6d371a27','冻结版本')
    idx=read(LEDGER);ref=Review()
    with connect() as db:
        setup(db)
        for t in ['SUBMISSION','REPORTINGOWNER']:
            paths=[]
            for q,h in idx['quarters'].items():
                m=INDEX/q/'manifest.json';p=INDEX/q/(t+'.parquet')
                check(sha(m)==h and sha(p)==read(m)['tables'][t]['sha256'],'申报索引')
                paths.append(str(p))
            db.read_parquet(paths).create_view(t)
        results=[review(db,r,ref) for r in read(cases)['cases'] if r['reason']=='conflict']
    unresolved=[x['key'] for x in read(PROOF)['scope'] if x['state']=='INSIDER_REVIEW']
    check(len(results)==2 and sorted(unresolved)==sorted([['insiders',*r['pk'].values(),n] for r in results for n in ['securityadcode','transactiondate']]),'范围')
    print(save_new(DEST,dict(plan=sha(PLAN),version=RULE,snapshot=V,program=sha(SCRIPT),source=sha(CHECK),scope=sha(PROOF),
        ledger=sha(LEDGER),quarters=len(idx['quarters']),results=results,remaining=unresolved,eligible=False,applied=0)),len(unresolved))
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
