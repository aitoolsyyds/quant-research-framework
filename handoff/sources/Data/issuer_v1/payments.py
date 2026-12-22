"""Individual issuer date fields. Cash declarations, record, ex, payable, split effective and first trading dates are distinct."""
from issuer_v1.capture import BASE,URLS,text
from issuer_v1.covers import *
from decimal import Decimal
from source02 import DEFS
CAPTURE='b4c2982cfac831f6205a367cbcf3718a6fef32c93340484303cfaf216f6cbb0c'
RECORD='56f65847d3e762aa86f8d1fe0e57140fe7501e864d7c565f227d9018a39294ac'
NOTE='35724c5bcd4b40a6fbf0c0f9623776e07d89248d7d9653841981d75ed070984c'
SHORT_MONTH={'Sept.':'September','Aug.':'August','Dec.':'December','Feb.':'February','Nov.':'November'}
DATE=r'[A-Z][a-z]*\.? \d{1,2}, 20(?:19|20)'
def iso(s):
    a,b=s.split(' ',1)
    return datetime.strptime(SHORT_MONTH.get(a,a)+' '+b,'%B %d, %Y').date().isoformat()
def expanded(d):
    return datetime.strptime(d,'%Y-%m-%d').strftime('%B %-d, %Y')
def pages(src):
    src.pin(BASE/'capture.py',CAPTURE)
    r=src.read(BASE/'public-receipt.json',RECORD)
    require(r['complete_set'] and r['program']==CAPTURE and not r['scheduled'] and set(r['records'])==set(URLS),'site set')
    docs={}
    for name,h in r['records'].items():
        rec=src.read(BASE/'raw'/(name+'.json'),h)
        require(rec['source']==URLS[name] and rec['checked_by']==CAPTURE and rec['code']==200 and rec['matched'] and not rec['auth'],'document receipt')
        digest=rec['raw_sha256']
        b=src.pin(BASE/'raw'/(digest+'.bin'),digest).read_bytes()
        require(len(b)==rec['size'] and datetime.fromisoformat(rec['received']).year>2020,'version')
        docs[name]=(text(b),dict(source=rec['source'],issuer_document_sha256=digest,document_received_at=rec['received'],
             first_public_at=None,first_historical_receipt=None,execution_confirmed=None,signal_available_at=None))
    return docs
def apple(src,docs):
    body,meta=docs['apple']
    require('Dividend amounts not split adjusted' in body and 'Reflects first date shares trade on a split-adjusted basis' in body,'nominal units')
    selected=body[body.index('October 29, 2020'):body.index('July 30, 2019')].strip()
    pattern=re.compile('('+DATE+') ('+DATE+') ('+DATE+r')(\* N/A 4-for-1 Stock Split| \$[.\d]+ Regular Cash)')
    ms=list(pattern.finditer(selected))
    require(' '.join(m.group(0) for m in ms)==selected and len(ms)==6,'Apple table')
    split=None
    cash=[]
    for m in ms:
        a,b,c=map(iso,m.groups()[:3])
        d=m[4]
        if d.endswith('Stock Split'):
            require(split is None,'repeat split')
            split=dict(meta,kind='split',symbol='AAPL',declared=a,record=b,first_adjusted_trade=c,new_per_old=4,
                       unit='new_shares_per_old_share',effected=None)
        else:
            cash.append(dict(meta,kind='cash',symbol='AAPL',declared=a,record=b,payable=c,
                         nominal_usd_per_share=str(Decimal(d.strip().split()[0][1:])),issuer_ex_date=None))
    require(split and [split[k] for k in ('declared','record','first_adjusted_trade')]==['2020-07-30','2020-08-24','2020-08-31'],'split dates')
    p=SEC/'原始申报文件/320193/000032019320000060/a8-kexhibit991q3202062.htm'
    receipt=src.read(p.with_suffix('.htm.json'),NOTE)
    raw=src.pin(p,receipt['sha256']).read_bytes()
    require(len(raw)==receipt['bytes'] and receipt['url']=='https://www.sec.gov/Archives/edgar/data/320193/000032019320000060/a8-kexhibit991q3202062.htm','exhibit')
    original=DEFS.parent.parent/'免费数据缺口攻关_第3轮/evidence/Apple_split_release.html'
    archived=src.pin(original,'ab2a91710eb27a640040701a43a3f4bee17b436064132d0cfe0d19a85216af3b').read_bytes()
    for v in [text(raw),text(archived)]:
        require(all(term in v for term in ('four-for-one stock split','August 24, 2020','split-adjusted basis on August 31, 2020',
             '$0.82 per share','August 13, 2020','August 10, 2020')),'split or dividend announcement')
    annual=SEC/'原始申报文件/320193/000032019320000096/aapl-20200926.htm'
    body=text(src.pin(annual,'698d89a3ebeaca661662a68d99041e895363ab05e8074e84604a02ae9bbf602a').read_bytes())
    matches=re.findall(r'On ('+DATE+r'), the Company effected a four\s*-for-one stock split to shareholders of record as of ('+DATE+r')',body)
    require(len(matches)==3,'annual split references')
    dates=only(set(matches),'effected date')
    split['annual_references']=len(matches)
    split['effected']=iso(dates[0])
    split['annual_accession']='0000320193-20-000096'
    split['exhibit']=receipt['url']
    require(iso(dates[1])==split['record']<split['effected']=='2020-08-28'<split['first_adjusted_trade'],'effected versus first trade')
    require('raised its quarterly dividend from $0.1925 to $0.205 per share beginning in May 2020' in body,'per-share basis')
    for row in cash:
        divisor=split['new_per_old'] if row['record']<split['effected'] else 1
        row['split_divisor']=divisor
        row['normalized_usd_per_share']=str(Decimal(row['nominal_usd_per_share'])/divisor)
        require(row['normalized_usd_per_share']==('0.1925' if row['record']<'2020-05-01' else '0.205'),'per-share comparison')
    return cash+[split]
def microsoft(src,docs):
    p=src.pin(HIST/'raw/MSFT_2020_10K.html','12e2d192b902e1fbd29cfdb504f60592d800440b2d4ab871c02bb6f23bcd80b0')
    body=text(p.read_bytes())
    out=[]
    for name,(s,meta) in sorted(docs.items()):
        if name=='apple':continue
        i=s.index('ex-dividend date')
        left=s[i-400:i+48]
        decl,money,pay,record,ex=re.findall(r'\$[\d.]+|'+DATE,left)[-5:]
        require(name=='ms'+iso(decl).replace('-','') and 'share' in left and 'record' in left,'MSFT announcement')
        amount=Decimal(money[1:])
        d,r,p,x=map(iso,(decl,record,pay,ex))
        require(d<x<r<p and amount.is_finite() and amount>0,'Microsoft cash dates')
        row=dict(meta,kind='cash',symbol='MSFT',declared=d,record=r,payable=p,issuer_ex_date=x,nominal_usd_per_share=str(amount),
            normalized_usd_per_share=str(amount),split_divisor=1,fiscal_2020_declaration_check=None)
        if d<='2020-06-30':
            date_line=' '.join(expanded(z) for z in [d,r,p])
            require(any(date_line+sep+str(amount)+' ' in body for sep in (' ',' $ ')),'Microsoft annual dates')
            row['fiscal_2020_declaration_check']='0001564590-20-034944'
        out.append(row)
    require(len(out)==5 and sum(bool(r['fiscal_2020_declaration_check']) for r in out)==4,'Microsoft count')
    return out
def public_events(src):
    doc=pages(src)
    rows=sorted(apple(src,doc)+microsoft(src,doc),key=lambda r:(r['symbol'],r['record']))
    require(len(rows)==len({(r['symbol'],r['kind'],r['declared']) for r in rows})==11,'expected set')
    require(all(r['declared']<r['record']<r.get('payable',r.get('first_adjusted_trade')) for r in rows),'date order')
    return rows
if __name__=='__main__':
    storage()
    src=Sources()
    rows=public_events(src)
    print('issuer documents',len(URLS),'original actions',len(rows),'cash with explicit ex dates',sum(bool(k.get('issuer_ex_date')) for k in rows),'pins',len(src.pins))
