"""Dated SEC class evidence and independent frozen-weight checks, without any new selection."""
from datetime import datetime
from zipfile import ZipFile
from pathlib import Path
from tempfile import TemporaryDirectory
from collections import defaultdict
from math import fsum
import re
from returns_v40 import M,F,guard,check,external_output_lock,connect,read,write,now,sha
from gp_months_v40 import X,Y,bind,save,rows
from unit_diagnostic_v40 import OUT as A
from jump_class_v40 import OUT as I, DOCS
from short_pair_v40 import OUT as S
from venue_dates_v40 import RAW,verify_doc,clean,compact,PACKAGE,filings,RECEIPT
from sec_snapshot import verify
CODE=Path(__file__).resolve()
OUT=X/('合伙份额原件复核-'+sha(CODE)[:12])
SOURCE=["1527709/000152770914000018/mcep-20131231x10k.htm","1527709/000156459020010494/mcep-10k_20191231.htm","1176334/000117633414000049/a2013123110-k.htm","1176334/000117633420000023/a2019123110-k.htm","1392091/000139209114000025/bkep-12312013x10k.htm","1392091/000143774920006224/bkep20191231_10k.htm","1635650/000119312515237623/d858339d424b4.htm","1635650/000163565020000007/gpp-20191231x10k.htm","1367064/000110465915014357/a14-24877_110k.htm","1367064/000136706418000006/a201710kaplp.htm","1617798/000119312515213488/d901177d424b4.htm","1617798/000161779817000006/ptxp201610k.htm","1647513/000164751319000009/nblx-20181231x10xk.htm","1647513/000164751320000014/nblx-20191231x10xk.htm","1344980/000110465914014607/a13-25090_110k.htm","1344980/000155837018000988/ahgp-20171231x10k.htm","1748773/000119312519157059/d596284d424b4.htm","1748773/000174877320000007/rattler201910-k.htm","1086600/000110465914014605/a13-25091_110k.htm","1086600/000155837020001103/arlp-20191231x10kbc62ed.htm","1615346/000104746914009279/a2222196z424b4.htm","1615346/000156459020007036/lmrk-10k_20191231.htm","1581990/000158199020000005/pagp-20191231.htm","1070423/000107042320000004/paa-20191231.htm","1635581/000119312515229075/d876955d424b4.htm","1635581/000162828018001014/a8point31130201710k.htm"]
NOTICES=["1070423/000110465920131091/tm2037363d1_8k.htm","1581990/000110465920131099/tm2037371d1_8k.htm","1647513/000164751319000059/nblx-20191216x8k.htm","1367064/000136706415000013/a2015q310qexlp.htm"]
NOTE='按信号截止前已披露的份额性质核验。提示正式普通股用途隔离，仅限已核日期与身份。原样本不变，不补位，不分摊费用，不推断没有其他错分。'
def run(db,td):
    pins={}
    bind(pins,A,'e844361bb74d993fb9e521a883b40bdb9bf1b5d75877aad81fc9a75ac3c54fa1','逐日待查候选.csv','名称线索.csv','两侧贡献归因.csv')
    bind(pins,I,'bd094749433546138a05b8cf817c510fee5d54aeba1f495094b2336bea020dcf','合伙份额历年申报.csv','逐席登记与成交依据.csv')
    bind(pins,S,'7bc4ef4855a4b5f3d89b8aef06c017c6059506349e24662c92a273abfb891a18','短线同码两端.parquet')
    bind(pins,Y,'825b3fdb27ff71bb15ec3ce0d64e7d463c46cf775eb45600f1b47818be31e784','一日延迟逐股.parquet')
    check(verify()=='1ea75eae96b0c6b83bd73460ec01d743847bfccf617692fc6ce3dfdedec46cb0','SEC')
    pins[str(RECEIPT)]=sha(RECEIPT)
    companies={v['cik']:v for v in rows(A/'名称线索.csv')}
    by=defaultdict(list)
    notices={}
    for i,rel in enumerate(NOTICES):
        notices[rel]=['december 14, 2020','december 14, 2020','december 30, 2019','beginning on november 4, 2015'][i]
    docs=[]
    with ZipFile(PACKAGE) as z:
        indexes={cik:{v[0].replace('-',''):v for v in filings(z,cik,'') if v[1] in ('10-K','10-Q','8-K','424B4') and v[5]<'2021'} for cik in companies}
        for rel in SOURCE+DOCS[1:]+NOTICES:
            num,acc,name=rel.split('/')
            c=num.zfill(10)
            f=indexes[c][acc]
            issuer=companies[c]
            t=issuer['ticker']
            check(f[6]==name and f[5][:10]<=issuer['last_day'],'master')
            info=verify_doc(rel)
            p=RAW/rel
            pins[str(p)]=info['sha256']
            pins[str(p.with_suffix('.htm.json'))]=info['receipt']
            s=compact(clean(p.read_text(errors='replace')))
            alias='EXLP' if rel==SOURCE[8] else t
            check(re.search(r'\b'+alias.lower()+r'\b',s),t+' symbol '+rel)
            if rel in notices:
                term=notices[rel]
                check(term in s and 'nasdaq global select market' in s,t+' notice')
                kind='name_change' if t=='APLP' else 'planned_transfer'
            else:
                anchor=re.search(r'(?:common units|class a shares),? representing limited partner(?:ship)? interests',s)
                if t=='PAA':term='common units and series a and series b preferred units, which represent limited partner interests'
                else:
                    check(anchor is not None,t+' class')
                    term=anchor.group()
                check(term in s,t+' interest')
                kind='class'
            row=dict(ticker=t,sid=issuer['sid'],cik=c,filing_symbol=alias,kind=kind,form=f[1],accepted=f[5],
                 accession=f[0],anchor=term,url='https://www.sec.gov/Archives/edgar/data/'+rel,sha256=info['sha256'])
            docs.append(row)
            by[t].append(row)
    save(td/'申报核对.csv',docs)
    check(len(by)==15 and len(docs)==37,'coverage')
    archive=rows(A/'逐日待查候选.csv')
    ledger=[]
    for r in archive:
        t=r['ticker']
        cutoff=datetime.fromisoformat(r['cutoff'])
        elig=[v for v in by[t] if datetime.fromisoformat(v['accepted'])<cutoff]
        base=max((v for v in elig if v['kind']=='class'),key=lambda v:v['accepted'])
        transition=next((v['accession'] for v in elig if v['kind']!='class'),'')
        check(base['sid']==r['sid'] and (transition or base['filing_symbol']==t),'issuer timing')
        check(t not in ('NBLX','PAA','PAGP','APLP') or transition,'transition absent')
        ledger.append(dict(ticker=t,sid=r['sid'],signal=r['d'],cutoff=r['cutoff'],cik=r['cik'],ref=base['accession'],
             disclosed=base['accepted'],transition=transition,up=int(r['up_r']),down=int(r['down_r']),scored=int(r['scored_n']),
             instrument='LIMITED_PARTNER_INTEREST',ordinary_research='ISOLATE',frozen_changed=False))
    save(td/'普通股资格隔离.csv',ledger)
    db.read_parquet(str(S/'短线同码两端.parquet')).create_view('s')
    db.read_parquet(str(Y/'一日延迟逐股.parquet')).create_view('y')
    q=db.execute
    keys={(r['sid'],r['signal']):r for r in ledger}
    ids=sorted(set(r['sid'] for r in ledger))
    check(len(keys)==12779,'days')
    for sid,d,n,u,v in q("select sid,d,scored_n,up_r,down_r from y where sid in (select unnest(?))",[ids]).fetchall():
        row=keys.pop((sid,str(d)))
        check((n,u,v)==(row['scored'],row['up'],row['down']),'frozen')
    check(not keys,'all keys')
    raw=q("""select t,ticker,d,n,up_r,down_r,if(r is null,null,y/x-1),cash,if(flag='match',k2/k1-1,null)
        from s where sid in (select unnest(?))""",[ids]).fetchall()
    limits={'all_hints':list(by),'mcep':['MCEP'],'cclp':['CCLP'],'most_seats':['CCLP','MCEP']}
    verify_rows=[]
    for r in rows(A/'两侧贡献归因.csv'):
        target=limits[r['subset']]
        effects=defaultdict(list)
        seats=0
        for t,name,d,n,u,v,p,c,a in raw:
            if name not in target or int(r['t'])!=t:continue
            pick=(u if r['method']=='up_r' else v)<=20
            seats+=int(pick)
            value=a if a is not None and r['scenario']=='substitution' else p
            for part in (value,c):
                if part is not None:effects[d].append((int(pick)*5-100/n)*part)
        net=fsum(fsum(v) for v in effects.values())/1507
        error=abs(net-float(r['net']))
        check(seats==int(r['seats']) and error<1e-12 and all(abs(float(r['prior_'+k])-net-float(r['residual_'+k]))<1e-12 for k in ('lo','hi')),'delta')
        verify_rows.append(dict(**r,max_delta=error))
    save(td/'贡献逐项复算.csv',verify_rows)
    return pins,dict(class_filings=len(docs)-len(notices),transition=len(notices),securities=len(by),positions=len(ledger),
        trend=sum(v['up']<=20 for v in ledger),reversal=sum(v['down']<=20 for v in ledger),checks=len(verify_rows))
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V4.0.lock'),connect() as db:
        if not OUT.exists():
            with TemporaryDirectory(dir=X) as tmp:
                td=Path(tmp)
                pins,stats=run(db,td)
                (td/CODE.name).write_bytes(CODE.read_bytes())
                write(td/'复验.json',dict(at=now(),pins=pins,stats=stats,grade='C',formal=False,
                   note=NOTE,files={p.name:sha(p) for p in td.iterdir()}))
                guard(OUT)
                td.rename(OUT)
        doc=read(OUT/'复验.json')
        check(all(sha(OUT/k)==h for k,h in doc['files'].items()) and all(sha(Path(k))==h for k,h in doc['pins'].items()),'readback')
        print(OUT,sha(OUT/'复验.json'),doc['stats'])

