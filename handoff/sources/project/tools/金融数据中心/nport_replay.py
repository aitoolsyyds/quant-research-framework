"""Reproduce selected N-PORT links from the original ZIP and recompute all five table counts."""
from collections import Counter,defaultdict
from datetime import datetime
from pathlib import Path
from zipfile import ZipFile
import csv,io,sys
from center import M,V,check,guard,sha,read,external_output_lock
from governance import WORK,RULE,PLAN
from normalize import connect
from evidence import save_new
from nport_links import ROOT,OUT as NP,inputs,FIELDS

SCRIPT=Path(__file__)
OUT=WORK/'基金持仓证券原包回查'/sha(SCRIPT)[:16]/NP.parent.name
def evidence(key):
    f=NP/key/'核验.json'
    item=read(f)
    check(item['binding']==sha(NP/(key+'.json')) and inputs(key)==read(NP/(key+'.json')) and
          all(sha(f.parent/n)==h for n,h in item['files'].items()),'原包摘要 '+key)
    return dict(source=sha(f),plan=sha(PLAN),snapshot=V,version=RULE,script=sha(SCRIPT),quarter=key,eligible=False)
def run(key):
    guard(OUT,4<<30)
    cfg=evidence(key)
    dest=OUT/(key+'.json')
    if dest.exists():
        check(read(dest)['binding']==cfg,'版本')
        print(key,sha(dest),flush=True)
        return
    summary=read(NP/key/'核验.json')['stats']
    actual=Counter()
    with connect() as db,ZipFile(ROOT/(key+'.zip')) as z:
        def fetch(t):
            meta=summary['tables'][t]
            with z.open(meta['member']) as f:
                reader=csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig',newline=''),delimiter='\t',strict=True)
                head=next(reader)
                check(head==meta['fields'],'原始表头')
                for row in reader:
                    if len(row)!=len(head):raise ValueError('原始行字段数 '+t)
                    actual[t]+=1
                    yield row
        q=db.execute
        sub={}
        for row in fetch('SUBMISSION'):
            x=dict(zip(summary['tables']['SUBMISSION']['fields'],row,strict=True))
            a=x['ACCESSION_NUMBER']
            check(a not in sub,'申报重复')
            dates=[datetime.strptime(x[k],'%d-%b-%Y').date().isoformat() for k in ('FILING_DATE','REPORT_DATE')]
            sub[a]=(x['SUB_TYPE'],*dates,x['REPORT_ENDING_PERIOD'])
        ids={}
        for t,k in [('REGISTRANT','CIK'),('FUND_REPORTED_INFO','SERIES_ID')]:
            cols=summary['tables'][t]['fields']
            values={v[cols.index('ACCESSION_NUMBER')]:v[cols.index(k)] for v in fetch(t)}
            check(len(values)==actual[t] and set(values)<=set(sub),'报告人关联 '+key)
            ids[t]=values
        for a,kind,cik,sid,filed,day,ending in q('select * from read_parquet(?)',[str(NP/key/'申报.parquet')]).fetchall():
            check((kind,filed,day,ending)==sub[a] and ids['REGISTRANT'].get(a)==cik
                and ids['FUND_REPORTED_INFO'].get(a)==sid,'申报日期或主体')
        links=defaultdict(list)
        h=summary['tables']['IDENTIFIERS']['fields']
        k,j,t,u=[h.index(v) for v in ('HOLDING_ID','IDENTIFIERS_ID','IDENTIFIER_TICKER','IDENTIFIER_ISIN')]
        for row in fetch('IDENTIFIERS'):
            if row[t]:links[row[k]].append((row[j],row[t],row[u]))
        details={};h=summary['tables']['FUND_REPORTED_HOLDING']['fields']
        k=h.index('HOLDING_ID');a=h.index('ACCESSION_NUMBER')
        ix=[h.index(x) for x in 'ISSUER_CUSIP ASSET_CAT ISSUER_TYPE INVESTMENT_COUNTRY UNIT DERIVATIVE_CAT'.split()]
        for row in fetch('FUND_REPORTED_HOLDING'):
            if row[a] not in sub:raise ValueError('不存在的申报号')
            key_id=row[k]
            if key_id not in links:continue
            tail=tuple(row[i] for i in ix)
            for ident,code,isin in links.pop(key_id):
                check(ident not in details,'标识重复')
                details[ident]=(row[a],key_id,code,tail[0],isin,*tail[1:])
        check(not links and len(details)==summary['refs'][2],'未关联')
        cur=q('select * from read_parquet(?)',[str(NP/key/'标识.parquet')])
        while chunk:=cur.fetchmany(32768):
            for acc,hid,ident,*vals in chunk:
                check(details.pop(ident)==(acc,hid,*vals),'持仓标识错配')
        check(not details and {t:v['rows'] for t,v in summary['tables'].items()}==actual,'提取遗漏')
    OUT.mkdir(parents=True,exist_ok=True)
    result=dict(binding=cfg,actual=dict(actual),tested=summary['refs'][2],eligible=False,
       limits='对所有显式交易代码追溯至原包。未提供代码或缺失证券号的行不得用近似名称填补。')
    print(key,save_new(dest,result),actual,result['tested'],flush=True)
if __name__=='__main__':
    check(len(sys.argv)>1,'应有批次')
    csv.field_size_limit(1<<24)
    with external_output_lock(M/'基金持仓标识原包回查.lock'):
        for key in sys.argv[1:]:run(key)
