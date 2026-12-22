"""Independent original filing reconciliation. Caller holds receipt.shared()."""
from decimal import Decimal
import xml.etree.ElementTree as ET
import receipt as r
import formula

ENTRY='8dea7958fb8adf175836c023ad7315a75f328f785ad75533603aedd8d69533fd'
PATH='Data/sec/current.json'
def require(ok):
    if not ok:raise ValueError('原件或用途不符')

def verify(row,raw):
    require(r.sha(raw)==row['sha256'])
    doc=ET.fromstring(raw)
    def content(x):return ''.join(x.itertext()).strip()
    facts={}
    nodes={}
    for x in doc.iter():
        if x.get('name'):facts.setdefault(x.get('name'),[]).append(x)
        if x.tag.endswith(('}context','}unit')):
            require(x.get('id') not in nodes)
            nodes[x.get('id')]=x
    def one(key,ref=None):
        v=[content(x) for x in facts['dei:'+key] if not ref or x.get('contextRef')==ref]
        require(len(v)==1)
        return v[0]
    cover=row['cover_context']
    require(one('DocumentType')==row['form']=='10-K' and one('AmendmentFlag')=='false')
    require(one('TradingSymbol',cover)==row['symbol'] and 'nasdaq' in one('SecurityExchangeName',cover).lower())
    require(one('Security12bTitle',cover).lower().startswith('common stock'))
    require(row['identity_key']==f"SEC:{row['cik']}:{row['accession']}:{cover}")
    require(not row['historical_rank_eligible'] and all(row[k] is None for k in
        ('permanent_security_id','first_public_at','first_received_at','signal_available_at','asof_class_membership','rule_available_at')))
    def context(ref,instant=False):
        n=nodes[ref]
        require(n.findtext('.//{*}identifier')==row['cik'])
        if ref!=cover:require(n.find('.//{*}segment') is None and n.find('.//{*}scenario') is None)
        if instant:require(n.findtext('.//{*}instant')==row['end'])
        else:require((n.findtext('.//{*}startDate'),n.findtext('.//{*}endDate'))==(row['fiscal_start'],row['end']))
    context(cover)
    amounts={}
    for key,a in row['amounts'].items():
        context(a['context'],key in ('assets','balance'))
        hits=[x for x in facts[a['tag']] if x.get('contextRef')==a['context']]
        require(len(hits)==a['occurrences']>0)
        for x in hits:
            require(nodes[x.get('unitRef')].findtext('{*}measure').split(':')[-1]==a['unit']=='USD')
            require(int(x.get('decimals'))==a['decimals']==-6 and int(x.get('scale'))==a['original_scale']==6)
            require(not x.get('sign') and Decimal(content(x).replace(',',''))*10**6==a['value'])
        amounts[key]=a['value']
    require(amounts['assets']==amounts['balance']>0 and amounts['revenue']-amounts['cost']==amounts['gp'])
    require(format(formula.evaluate('gross_profit_assets',dict(gross_profit=amounts['gp'],assets=amounts['assets']),'USD','annual_usd'),'.10f')==row['arithmetic']['value'])
    return dict(issuer=row['issuer'],end=row['end'],accession=row['accession'],accepted=row['accepted_ny'],
                excluded=row['other_notes_excluded'],same=row['same_label_notes'],amounts=amounts)

def read():
    try:
        root=r.ROOT
        entry=r.raw_file(root,PATH)
        if r.sha(entry)!=ENTRY:return {'state':'unreviewed'},[]
        p=r.parse(entry)
        base='Data/sec/'+p['manifest']
        raw=r.raw_file(root,base)
        require(r.sha(raw)==p['sha256'])
        m=r.parse(raw)
        require(m['batch_id']==p['batch_id'] and not any(m['permissions'].values()) and
                m['allowed_uses']==['edgar_original_fields','cover_context','unit_reconciliation'])
        papers={}
        for path,pin in m['sources'].items():
            require(path.startswith('results/'))
            data=r.raw_file(root.parent,path[8:],48*1024*1024)
            require(r.sha(data)==pin)
            if path.endswith(('.htm','.html')):papers[pin]=data
        for name,pin in m['files'].items():
            data=r.raw_file(root,base.rsplit('/',1)[0]+'/'+name)
            require(r.sha(data)==pin)
            if name=='fields.json':fields=r.parse(data)
        require(fields['not_for_ranking'] and len(fields['records'])==len(papers)==2)
        rows=[verify(row,papers.pop(row['sha256'])) for row in fields['records']]
        require(r.raw_file(root,PATH)==entry)
        return dict(state='fields_only',batch_id=p['batch_id'],sha256=p['sha256'],entry=ENTRY,
            fields=m['files']['fields.json'],sources=len(m['sources']),scope=m['allowed_uses'],rank=False,current=False),rows
    except (OSError,ValueError,TypeError,KeyError,ET.ParseError,ArithmeticError,AttributeError):
        return {'state':'failed'},[]
