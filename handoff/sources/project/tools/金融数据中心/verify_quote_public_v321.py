"""Re-read raw regulator files and bind issuer disclosures without using prices as join keys."""
from quote_public_v321 import (M,check,bind,guard,Path,read,write,record,sha,task_check,external_output_lock,
    TemporaryDirectory,csvfile,connect,REPORT,DEST,SEC,INDEX,FIN,INS,K,STOCK,RAW,R,Counter,defaultdict,date,csv,re)
from insider_xml import RAW as ORIGINAL
from terminal_docs_v32 import verify_doc
from terminal_clauses_v32 import clean,compact
from decimal import Decimal as D
from zipfile import ZipFile
from xml.etree import ElementTree as ET
import io
from datetime import datetime
HERE=Path(__file__).resolve()
OUT=DEST/('监管原件复验-'+sha(HERE)[:12])
AUDIT=OUT/'核对.json'
def contents(p):
    with p.open(encoding='utf-8-sig') as f:return list(csv.DictReader(f))
def package(rows,pins):
    needed=defaultdict(set)
    for r in rows:needed[r['part']].add((r['acc'],r['row_id']))
    found={}
    for part,keys in sorted(needed.items()):
        p=INS/(part+'.zip')
        m=read(INDEX/part/'manifest.json')
        bind(p,m['archive'],pins)
        with ZipFile(p) as z:
            def lines(table,keys):
                with z.open(m['tables'][table]['member']) as f:
                    header=f.readline().decode('utf-8-sig').rstrip().split('\t')
                    keep={k.encode('ascii') for k in keys}
                    for line in f:
                        if line.partition(b'\t')[0].strip(b'"') in keep:
                            vals=next(csv.reader([line.decode('utf8')],delimiter='\t'))
                            yield dict(zip(header,vals,strict=True))
            accs={a for a,num in keys}
            sub={r['ACCESSION_NUMBER']:r for r in lines('SUBMISSION',accs)}
            check(set(sub)==accs,'submission')
            for r in lines('NONDERIV_TRANS',accs):
                a,k=r['ACCESSION_NUMBER'],r['NONDERIV_TRANS_SK']
                if (a,k) not in keys:continue
                check((part,a,k) not in found,'duplicate')
                found[part,a,k]=sub[a],r
    check(len(found)==len(rows)==612,'raw rows')
    for r in rows:
        s,t=found[r['part'],r['acc'],r['row_id']]
        check((s['ISSUERCIK'],s['ISSUERTRADINGSYMBOL'].upper(),s['DOCUMENT_TYPE'],t['SECURITY_TITLE'],t['TRANS_CODE'],
               t['TRANS_PRICEPERSHARE_FN'],datetime.strptime(t['TRANS_DATE'],'%d-%b-%Y').date().isoformat())==
              tuple(r[k] for k in ['issuer_cik','ticker','form','title','kind','price_note','dt']),'raw identity')
    return found

def bars(db,pins):
    for m,v in [(K/'raw.parquet','r'),(DEST/'全键量价索引.csv','keys')]:
        if v=='r':db.read_parquet(str(m)).create_view(v)
        else:db.read_csv(str(m),sample_size=-1,dtype={'multiplier':'VARCHAR'}).create_view(v)
    db.read_parquet([k for k in read(STOCK)['files'] if k in read(REPORT)['pins']],hive_partitioning=False).create_view('s')
    data=db.execute("""select k.ticker,k.dt::varchar,k.multiplier,r.ordinal,s.low,s.high,s.volume,k.cnms,k.over_primary,k.over_ref
        from keys k join s on k.ticker=s.ticker and k.dt::varchar=s.date join r on s.ticker=r.ticker and r.date=s.date
        order by 1,2""").fetchall()
    tape={}
    for name in read(REPORT)['pins']:
        f=Path(name)
        if f.parent==FIN and f.suffix=='.txt':
            with f.open() as stream:
                volume={}
                for row in csv.DictReader(stream,delimiter='|'):
                    if row['Symbol']:volume[row['Symbol']]=int(row['TotalVolume'])
            tape[datetime.strptime(f.stem[-8:],'%Y%m%d').date().isoformat()]=volume
    prev=None
    ranges={}
    for t,d,m,i,lo,hi,v,status,po,ro in data:
        if t!=prev:
            lines=(RAW.parent/'raw'/(t+'.csv')).read_text(encoding='ascii').splitlines()
            prev=t
        dt,o,h,l,c,w=lines[i-1].split(',')
        check(datetime.strptime(dt,'%m/%d/%Y').date().isoformat()==d,'raw date')
        mult=R(m)
        ranges[t,d]=R(lo)*mult,R(hi)*mult,R(l),R(h)
        n=tape.get(d,{}).get(t)
        check(status==('NO_FILE' if d not in tape else 'NO_EXACT_SYMBOL' if n is None else 'LINK_ONLY'),'coverage')
        check((po,ro)==(None if n is None or mult!=1 else n>D(v),None if n is None else n>D(w)),'daily tape')
    check(len(ranges)==len(data)==7886 and len(tape)==210,'control dates')
    return ranges
def match(p,limits):
    if not p or R(p)<=0:return 'NO_PRICE'
    a,b,c,d=limits
    return ('NEITHER','REFERENCE_ONLY','PRIMARY_ONLY','BOTH')[2*int(a<=R(p)<=b)+int(c<=R(p)<=d)]
def parse_one(row,tr,pins):
    acc=row['acc']
    rel=str(int(row['issuer_cik']))+'/'+acc.replace('-','')+'/'+acc+'.txt'
    path=ORIGINAL/rel
    info=verify_doc(rel)
    bind(path,info['sha256'],pins)
    bind(path.with_suffix('.txt.json'),info['receipt'],pins)
    doc=path.read_bytes()
    check(doc.count(b'<ownershipDocument')==1 and acc.encode() in doc[:1800] and b'<!DOCTYPE' not in doc[:doc.index(b'</ownershipDocument>')].upper(),'xml '+acc)
    root=ET.fromstring(doc[doc.index(b'<ownershipDocument'):doc.index(b'</ownershipDocument>')+20])
    check(int(root.findtext('issuer/issuerCik'))==int(row['issuer_cik']) and root.findtext('documentType')==row['form']
        and root.findtext('issuer/issuerTradingSymbol').strip().upper()==row['ticker'],'EDGAR header '+acc)
    matches=[]
    for i,tx in enumerate(root.findall('nonDerivativeTable/nonDerivativeTransaction'),1):
        if (tx.findtext('transactionDate/value')!=row['dt'] or tx.findtext('transactionCoding/transactionCode')!=row['kind']
           or tx.findtext('securityTitle/value','').strip()!=row['title'].strip()
           or tx.findtext('transactionAmounts/transactionAcquiredDisposedCode/value')!=tr['TRANS_ACQUIRED_DISP_CD']):continue
        size=tx.findtext('transactionAmounts/transactionShares/value','')
        if size and tr['TRANS_SHARES'] and D(size)!=D(tr['TRANS_SHARES']):continue
        matches.append((i,tx))
    url='https://www.sec.gov/Archives/edgar/data/'+rel
    if len(matches)!=1:return url,len(matches),None,None,'','',None
    pos,tx=matches[0]
    fields=tx.find('transactionAmounts/transactionPricePerShare')
    value=tx.findtext('transactionAmounts/transactionPricePerShare/value','')
    notes={r.get('id'):' '.join(r.itertext()) for r in root.findall('footnotes/footnote')}
    ids=[e.get('id') for e in fields.findall('.//footnoteId')] if fields is not None else []
    foot=' '.join(notes[k] for k in ids)
    alltext=' '.join(notes.values()).lower()
    return url,1,pos,value,foot,alltext,','.join(ids)
def verify(db,td):
    pins={}
    bind(REPORT,'4e5be1ccf1dd03f68163332bb911cd5ee030783e98dd8e9a024f8b7a35679298',pins)
    prior=read(REPORT)
    check(not prior['returns_read'] and prior['applied']==0,'sealed')
    for p,h in prior['pins'].items():check(sha(Path(p))==h,p)
    for n,h in prior['files'].items():bind(DEST/n,h,pins)
    rows=contents(DEST/'监管申报范围.csv')
    base=package(rows,pins)
    limits=bars(db,pins)
    offering='1507957/000114420415032101/v410951_424b5.htm'
    info=verify_doc(offering)
    p=ORIGINAL/offering
    bind(p,info['sha256'],pins)
    bind(p.with_suffix('.htm.json'),info['receipt'],pins)
    s=compact(clean(p.read_text(errors='replace'))).lower()
    check('public offering price $ 7.750' in s and 'ideal power' in s,'offering price')
    review=[]
    for r in rows:
        sub,tr=base[r['part'],r['acc'],r['row_id']]
        rg=limits[r['ticker'],r['dt']]
        old=tr['TRANS_PRICEPERSHARE']
        check(match(old,rg)==r['inside_range'],'range replay')
        if r['inside_range']=='BOTH' and r['front']!='True':continue
        url,num,pos,value,note,context,ids=parse_one(r,tr,pins)
        actual=match(value,rg) if pos else 'AMBIGUOUS'
        same='未唯一定位' if not pos else ('金额相同' if D(old)==D(value) else '精度或数值不同') if old and value else '缺结构价格'
        fact='未判定成交时段'
        if 'weighted average' in note.lower():fact='价格脚注有加权均价'
        if r['ticker']=='IPWR' and r['dt']=='2015-05-15':
            check(value and D(value)==D('7.75'),'IPWR')
            fact+='，与同期发行价同值，未证实交易类型'
        if r['ticker']=='TNDM' and r['dt']=='2017-10-13':
            check('underwritten registered public offering' in context,'TNDM')
            fact='文件明确涉及承销发行'
        if r['ticker']=='PAVM' and r['dt']=='2017-09-11':
            check(not value and 'approximately $6.383' in note and match('6.383',rg)=='BOTH','PAVM')
            fact='脚注约数落在两区间内，未补值'
        low=high=None
        found=re.search(r'prices ranging from [$]([.0-9]+) to [$]([.0-9]*[0-9])',note,re.I)
        if found:
            low=match(found[1],rg)
            high=match(found[2],rg)
        review.append([r['ticker'],r['dt'],r['front'],r['acc'],r['row_id'],r['form'],r['kind'],r['title'],url,
            num,pos,ids,same,r['inside_range'],actual,low,high,fact,old,value])
    cols='ticker dt front accession quarter_row form kind title source matches xml_row note price_comparison quarter_range original_range lower_range upper_range note_type quarter_price original_price'.split()
    csvfile(td/'逐份核对.csv',[cols]+review)
    check(len(review)==73 and len(set(r[3] for r in review))==63,'reviews')
    check(len(contents(td/'逐份核对.csv'))==len(review),'export')
    groups=Counter(('前20' if r[2]=='True' else '同组补核',r[12],r[13],r[14]) for r in review)
    check(sum(v for k,v in groups.items() if k[0]=='前20')==47,'top cases')
    csvfile(td/'精度影响.csv',[['核对范围','原件匹配','季包对照','原件对照','记录数']]+[[*k,v] for k,v in sorted(groups.items())])
    return dict(code=sha(HERE),pins=pins,files={p.name:sha(p) for p in td.iterdir()},days=7886,tapes=210,rows=612,
        documents=63,xml_items=73,unique=sum(r[9]==1 for r in review),groups=[[*k,v] for k,v in sorted(groups.items())],
        secondary='https://www.sec.gov/Archives/edgar/data/'+offering,returns_read=False,labels_released=0,applied=0,formal=False,
        scope='全键复验报送量与价格区间，按季度、申报号和行号回查原包。前20全部交易与固定组区间例外追至申报原件，按主体、表单、代码、日期、交易类型、证券名称、增减及股数找行，不按价格找行。均价与发行价不作为开盘价。修订、未唯一匹配、价格缺口保留。')
if __name__=='__main__':
    guard(OUT,4<<30)
    with external_output_lock(M/'V3.2.lock'),connect() as db,TemporaryDirectory(dir=DEST) as tmp:
        td=Path(tmp)
        task_check()
        proof=verify(db,td)
        write(td/AUDIT.name,proof)
        if not OUT.exists():td.rename(OUT)
        check(read(AUDIT)==proof and all(sha(OUT/n)==h for n,h in proof['files'].items()),'readback')
        record('04',AUDIT)
        print(AUDIT,sha(AUDIT),proof['unique'],proof['groups'])

