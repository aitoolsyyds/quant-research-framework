"""Verify the independent 01 receipt and the additive field-only view. Mutations exist in memory only."""
from edgar02 import *
from refresh02 import save_evidence
from html.parser import HTMLParser
from copy import deepcopy
PIN='3c1780e875e139beb195a8fb48130d4ea053e43da80d0013e0319105d7ff9af3'
RECEIPT='7f62be43ccfa8daac4f6b65cafe39083b3405d773c307fa80a10f86ed5dbc695'
class Page(HTMLParser):
    def __init__(self):
        super().__init__()
        self.urls=[]
        self.ids=[]
        self.headings=[]
        self.details=0
        self.numbers=[]
    def handle_starttag(self,tag_,attrs):
        a=dict(attrs)
        require(tag_ not in ('script','iframe','img','form','object','embed','video','base') and not any(k.startswith('on') for k in a),'active content')
        if 'id' in a:self.ids.append(a['id'])
        if tag_=='summary':self.details+=1
        if tag_=='a':self.urls.append(a['href'])
    def handle_data(self,text):
        if re.fullmatch(r'[0-9]+(?:,[0-9]{3})+',text):self.numbers.append(text)
def validate_view(page,data):
    read=Page()
    read.feed(page.decode())
    read.close()
    require(read.details==4 and len(read.ids)==len(set(read.ids)) and len(read.urls)==8,'navigation')
    require(all(x[1:] in read.ids if x.startswith('#') else x.startswith('https://www.sec.gov/') for x in read.urls),'link destinations')
    for r in data['records']:
        require(r['source'] in read.urls and r['index'] in read.urls,'original links')
        for part in r['amounts'].values():
            require(f"{part['value']//1000000:,}" in read.numbers,'display units')
    return dict(expanders=read.details,public_links=len([u for u in read.urls if u.startswith('https://')]),active_content=False)
def counter(m,files):
    pins=Sources()
    framework=MVP/'Framework'
    p=framework/'02-sec-receipt-ec780098e30d9ee6.json'
    a=pins.read(p,RECEIPT)
    header=dict(state='fields_only',batch_id=m['batch_id'],sha256=PIN,entry=digest(DATA/'sec/current.json'),
           fields=m['files']['fields.json'],sources=len(m['sources']),scope=m['allowed_uses'],rank=False,current=False)
    require(all(a[k]==v for k,v in header.items()) and not a['positions'] and not a['historical_picks'],'scope')
    rows=json.loads(files['fields.json'])['records']
    inputs=[dict(issuer=r['issuer'],end=r['end'],accession=r['accession'],accepted=r['accepted_ny'],
       excluded=r['other_notes_excluded'],same=r['same_label_notes'],amounts={k:v['value'] for k,v in r['amounts'].items()}) for r in rows]
    require(len(a['refresh'])==2 and a['refresh'][0]<a['refresh'][1] and a['copies']==len(inputs)==2,'repeated refresh')
    require(sum(len(r['amounts']) for r in inputs)==a['original_checks']==10,'original checks')
    require(all(sorted(r['amounts'])==sorted(a['report_fields']) for r in inputs),'fields')
    require(sha(json.dumps(inputs,sort_keys=True).encode())==a['reports_sha256'],'received values by accession')
    times={}
    for p in (framework/'events').glob('*.json'):
        b=check_path(p,framework).read_bytes()
        if not any(x.encode() in b for x in a['refresh']):continue
        ev=json.loads(b)
        t=ev.get('checked')
        if t not in a['refresh'] or ev.get('task')!=a['task']:continue
        require(t not in times and ev['trigger']=='manual' and ev['code']==a['program'] and ev['status']=='verified','refresh')
        require(ev['sec']==header and sha(b)==p.stem,'scope in event')
        require(datetime.fromisoformat(t)>=datetime.fromisoformat(m['published_at']),'receipt order')
        times[t]=p.stem
        pins.pin(p,p.stem)
    require(sorted(times)==a['refresh'],'both manual refreshes')
    verify_sources(pins.pins)
    return dict(task=a['task'],events=times,receipt_sha256=RECEIPT,receiver_files=pins.pins,
           checked_fields=a['report_fields'],checked_amounts=a['original_checks'],receipt_payload=a['reports_sha256'],scope=header)
def anti_tests(rows):
    results={}
    for record in rows:
        msft=record['symbol']=='MSFT'
        path=HIST/'raw/MSFT_2020_10K.html' if msft else SEC/'原始申报文件/320193/000032019320000096/aapl-20200926.htm'
        raw=path.read_bytes()
        require(sha(raw)==record['sha256'],'test fixture')
        root=ET.fromstring(raw)
        def fact(name,ref):
            return next(x for x in root.iter() if x.get('name')==name and x.get('contextRef')==ref)
        gp=fact('us-gaap:GrossProfit',record['amounts']['gp']['context'])
        assets=fact('us-gaap:Assets',record['amounts']['assets']['context'])
        exchange=fact('dei:SecurityExchangeName',record['cover_context'])
        symbol=fact('dei:TradingSymbol',record['cover_context'])
        amendment=next(n for n in root.iter() if n.get('name')=='dei:AmendmentFlag')
        def bad(label,node,attr,val):
            key=record['symbol']+'_'+label
            orig=deepcopy(node)
            if attr:node.set(attr,val)
            else:
                node[:]=[]
                node.text=val
            variant=ET.tostring(root,encoding='utf-8')
            node.clear()
            node.attrib.update(orig.attrib)
            node.text=orig.text
            node.tail=orig.tail
            node[:]=list(orig)
            try:extract(variant,record)
            except (ValueError,KeyError) as e:results[key]=str(e)[:88]
            else:raise AssertionError(key)
        # The XML library's re-encoding must not itself invalidate an unmutated control.
        require(extract(ET.tostring(root,encoding='utf-8'),record)['amounts']==record['amounts'],'xml round trip')
        bad('scale',gp,'scale','3')
        bad('wrong_unit',assets,'unitRef','shares')
        bad('amended',amendment,None,'true')
        bad('other_exchange',exchange,None,'NYSE')
        bad('ticker',symbol,None,'DIFFERENT')
        bad('wrong_date',assets,'contextRef',record['amounts']['gp']['context'])
        bad('same_total_wrong_amount',gp,None,'123,456')
        require(extract(ET.tostring(root,encoding='utf-8'),record)['amounts']==record['amounts'],'control after changes')
    return results
def main():
    src,files,summary=build()
    src.code('leaf02.py')
    src.code('handoff.py')
    with locked(MVP,False):
        manifest=checked('sec',PIN)
        require(manifest['summary']==summary and manifest['sources']==src.pins and manifest['files']=={k:sha(v) for k,v in files.items()},'regenerate')
        receipt=counter(manifest,files)
    records=json.loads(files['fields.json'])
    view=validate_view(files['index.html'],records)
    failures=anti_tests(records['records'])
    with locked(MVP,False):
        require(manifest==checked('sec',PIN),'withdrawal during tests')
        result=dict(verification=receipt,view=view,mutations=failures,scope=summary,validator=digest(DATA/'verify_sec02.py'))
        output=DATA/'readback-sec-01.json'
        if not output.exists():put(output,encode(dict(result,checked=utc())))
        copy=json.loads(output.read_bytes())
        copy.pop('checked')
        require(copy==result,'prior check differs')
        print(digest(output),receipt['checked_amounts'],len(failures),view)
if __name__=='__main__':main()
