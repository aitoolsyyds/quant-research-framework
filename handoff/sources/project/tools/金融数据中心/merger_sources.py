from gp_lineage import lib,gp
from vintages import *
from filing_history import fetch
ids={'CNTM':('0001895249',['0001410578-24-000810','0001104659-24-066923','0001410578-24-001462','0001410578-24-002096']),
     'ASBP':('0001847345',['0001493152-24-032815','0001493152-25-001441','0001641172-25-003291','0001641172-25-010316','0001641172-25-023566'])}
def gather():
    guard(Q)
    prior=read(Q/'Q21_gp_lineage.json')
    check(sha(Path(prior['file']))==prior['sha256'],'lineage')
    reports={}
    with zipfile.ZipFile(archive) as z:
        for ticker,(cik,accessions) in ids.items():
            mapping=submissions(z,cik)
            for acc in accessions:
                filing=mapping[acc]
                rel=str(int(cik))+'/'+acc.replace('-','')+'/'+filing['primaryDocument']
                rec,s=fetch(rel)
                reports[acc]=dict(ticker=ticker,filing=filing,rel=rel,raw=rec)
                print(ticker,acc,len(s),flush=True)
    write(Q/'Q14_merger_docs.json',dict(catalog=prior['catalog'],at=now(),status='PARTIAL',reports=reports,source=sha(Q/'Q21_gp_lineage.json')))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'申报.lock'):gather()
