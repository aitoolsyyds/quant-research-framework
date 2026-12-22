"""Read the live table catalog and probe full-history access without following signed links."""
import json,re,time,urllib.request,urllib.error,hashlib
from datetime import datetime,timezone
from center import A,guard,check,sha,read,write,now,M,external_output_lock,address,Probe
from acquire import retry
from governance import WORK,SNAP,PLAN

def get(url,probe=False):
    def request():
        try:
            with urllib.request.build_opener(Probe()).open(url,timeout=25) as r:
                if probe:return 'DIRECT_ZIP' if r.read(2)==b'PK' else 'UNEXPECTED'
                return r.read()
        except urllib.error.HTTPError as e:
            if probe and e.code in (302,303,307) and e.headers.get('Location','').startswith('https://'):
                return 'SIGNED_REDIRECT'
            raise
    return retry(request)

def run():
    guard(WORK)
    check(sha(SNAP)==read(PLAN)['binding']['inventory'],'scope')
    frozen=read(SNAP)
    index=json.loads(get(A+'schema'))
    tables=index['tables']
    check(len(tables)==len(set(tables))==index['count'] and all(re.fullmatch('[a-z0-9_]+',t) for t in tables),'schema')
    folder=WORK/'授权盘点'/datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    guard(folder)
    folder.mkdir(parents=True)
    results=dict(at=now(),catalog=tables,added=sorted(set(tables)-set(frozen)),removed=sorted(set(frozen)-set(tables)),
        frozen=sha(SNAP),tables={},license='UNVERIFIED',scope='Endpoint probe only. No new archives, usage rights or retention inferred.')
    receipt=folder/'接口核对.json'
    write(receipt,results)
    for name in tables:
        guard(folder)
        row={'at':now(),'years':'full'}
        try:
            sql=get(A+'schema/'+name+'?format=sqlite').decode()
            fields=re.findall(r'^\s+"(\w+)"\s+\w+',sql,re.M)
            prior=frozen.get(name,{})
            row.update(schema_sha=hashlib.sha256(sql.encode()).hexdigest(),fields=fields,
                       same_fields=bool(fields) and fields==prior.get('fields'),same_schema=sql==prior.get('schema'))
            time.sleep(.65)
            row['access']=get(address(name),True)
        except urllib.error.HTTPError as e:row['access']='HTTP_'+str(e.code)
        except (OSError,ValueError) as e:row['access']=type(e).__name__
        results['tables'][name]=row
        write(receipt,results)
        print(name,row['access'],row.get('same_fields'),flush=True)
        time.sleep(.65)
    results['completed']=now()
    write(receipt,results)
    check(read(receipt)==results and set(results['tables'])==set(tables),'readback')
    print(receipt)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'接口盘点.lock'):run()
