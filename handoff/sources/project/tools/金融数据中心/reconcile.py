"""Compare complete logical rows in both directions, source ZIP vs release candidate."""
import tempfile,zipfile,shutil,sys
from center import M,O,V,read,write,guard,sha,now,external_output_lock,check
from normalize import connect,quote
from quality import Q
from pathlib import Path

def compare(t,i):
    path=Path(i['path'])
    manifest=O/'02_标准化数据'/t/V/'manifest.json'
    meta=read(manifest)
    guard(Q,meta['expanded']*6)
    check(sha(path)==meta['sha256'],'source drift')
    receipt=Q/(t+'_transport.json')
    if receipt.exists():
        r=read(receipt)
        if r['manifest']==sha(manifest) and r['exact'] and all(sha(Path(p))==h for p,h in meta['files'].items()):
            print(t,'verified previous comparison',flush=True)
            return
    with tempfile.TemporaryDirectory() as td,connect() as d:
        csv=Path(td)/'source.csv'
        with zipfile.ZipFile(path) as z,z.open(meta['member']) as src,csv.open('xb') as out:
            shutil.copyfileobj(src,out,8<<20)
        d.read_parquet(list(meta['files']),hive_partitioning=False).create_view('normalized')
        cols=','.join(map(quote,i['fields']))
        types='{'+','.join("'"+c+"':'VARCHAR'" for c in i['fields'])+'}'
        d.execute(f"""create table source_rows as select * from read_csv('{csv}',columns={types},header=true,auto_detect=false,delim=',',quote='"',escape='"',nullstr='__RECON_NO_NULL__',strict_mode=true)""")
        query='select '+('distinct ' if meta['duplicate_rows'] else '')+cols+' from source_rows'
        norm='select '+cols+' from normalized'
        n=d.execute('select count(*) from source_rows').fetchone()[0]
        delta=d.execute(f"""select count(*) from ({query} except all {norm})""").fetchone()[0]
        actual=d.execute('select count(*) from normalized').fetchone()[0]
        expected=d.execute('select count(*) from ('+query+')').fetchone()[0] if meta['duplicate_rows'] else n
        report=dict(manifest=sha(manifest),table=t,rows=n,normalized=actual,source_only=delta,normalized_only=actual-expected+delta,at=now(),exact=delta==0 and actual==expected and n==meta['rows'])
        write(receipt,report)
        check(report['exact'],'round trip failed')
        print(t,n,'source rows reconciled',flush=True)
if __name__=='__main__':
    guard()
    with external_output_lock(M/'回溯.lock'):
        inv=read(M/'冻结任务.json')
        for t in sys.argv[1:]:compare(t,inv[t])
