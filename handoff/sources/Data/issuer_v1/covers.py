"""SEC cover evidence by accession and context, with separate web-field and local-byte paths."""
from issuer_v1.notes import *
from edgar02 import tag,text as xmltext,only,HIST
import re,xml.etree.ElementTree as ET
OBS='e8100b468e5096d613d8b649ed4875049765f137154813f190247ae45d1b2ed5'
INDEX='4e0e2e5823e1096726b1f841fd0d49329fd5d2961db62880e049e03578cd3653'
REG='5ea81cd99e94a701cf2129a3f767322961c02de0df94fbbddf488802c2606a9f'
LOCAL={'0001564590-19-037549':'5da029f17777f3269cc1f6f5f7fdbb7da05b078b88ecbf6ba2056e2d938d4ac3',
       '0000320193-20-000062':'bcd34c952ce85743be867f86bff01bffc68be194f9cf2dddb3db70a255545ed3',
       '0000320193-20-000096':'e8e8816ad7921a1b1137dcd904816081dd579691f726ab41224a9ced8355239b',
       '0001564590-20-034944':REG}
def lookup(src,a,b):
    ad=a['accession']
    if LOCAL[ad]==REG:
        rows=src.read(HIST/'derived/source_registry.json',REG)
        m=only((r for r in rows if r['source_id']=='MSFT_2020_10K.html'),'registry')
        require(m['accession']==ad and int(m['issuer_cik'])==int(a['cik']),'original link')
        p=HIST/'raw/MSFT_2020_10K.html'
        at=m['downloaded_at_utc']
    else:
        p=SEC/'原始申报文件'/str(int(a['cik']))/ad.replace('-','')/b['document']
        m=src.read(p.with_suffix('.htm.json'),LOCAL[ad])
        at=m['at']
    require(m['url']==b['source'] and datetime.fromisoformat(at)>datetime.fromisoformat(a['accepted_ny']),'receipt origin')
    buf=src.pin(p,m['sha256']).read_bytes()
    require(len(buf)==m['bytes'] and b'<!DOCTYPE' not in buf and b'<!ENTITY' not in buf,'original file')
    # Treat all scripts as inert bytes. The length check alone cannot establish byte equivalence.
    scripts=re.findall(rb'(?is)<script\b[^>]*>.*?</script>',buf)
    require(len(scripts)==1 and len(buf)-len(scripts[0])==b['index_bytes'],'served length explanation')
    root=ET.fromstring(buf)
    covers=defaultdict(dict)
    identifiers=defaultdict(list)
    for n in root.iter():
        name=n.get('name','')
        if not name.startswith('dei:'):continue
        key=name[4:]
        if key in KEYS:
            ctx=n.get('contextRef')
            require(ctx and key not in covers[ctx],'duplicate original field')
            covers[ctx][key]=xmltext(n)
        elif key in ('EntityCentralIndexKey','DocumentType','DocumentPeriodEndDate','AmendmentFlag'):
            identifiers[key].append(xmltext(n))
    require(identifiers['EntityCentralIndexKey']==[a['cik']] and identifiers['DocumentType']==[a['form']] and
        identifiers['AmendmentFlag']==['false'] and datetime.strptime(only(identifiers['DocumentPeriodEndDate'],'period'),'%B %d, %Y').date().isoformat()==b['period_end'],'entity fields')
    cc=a['context']
    c=only((node for node in root.iter() if tag(node)=='context' and node.get('id')==cc),'common context')
    dims=[xmltext(n) for n in c.iter() if tag(n) in ('explicitMember','typedMember')]
    require(dims==['us-gaap:CommonStockMember'] and [xmltext(n) for n in c.iter() if tag(n)=='identifier']==[a['cik']]
            and [xmltext(n) for n in c.iter() if tag(n)=='endDate']==[b['period_end']],'CIK / period / class')
    values=covers.pop(cc)
    require(len(covers)==a['other_note_contexts'] and all('notes' in v['Security12bTitle'].lower() for v in covers.values()) and
              sum(1 for v in covers.values() if v.get('TradingSymbol')==a['symbol'])==a['same_symbol_notes'],'notes excluded')
    return dict(scope='local_inline_xbrl',title=values['Security12bTitle'],symbol=values['TradingSymbol'],venue=values['SecurityExchangeName'],
            sha256=m['sha256'],downloaded_at=at,served_bytes=len(buf),script_bytes=len(scripts[0]),raw_index_byte_equivalence=None)
def classification(a,b,c):
    require(c['symbol']==a['symbol'] and c['title']==a['security_title'] and c['venue'].lower() in ('the nasdaq stock market llc','nasdaq')
          and a['market_dei']=='NASDAQ' and a['dimension']==TARGET and a['symbol']==CIK[a['cik']],'common cover cross-check')
    require(a['form']==b['form'] and a['period_end']==b['period_end'] and a['filed']==b['filed'] and a['index']==b['index']
        and a['accession']==b['accession'] and datetime.fromisoformat(a['accepted_ny']).strftime('%Y-%m-%d %H:%M:%S')==b['accepted_ny_wall'],'independent index fields')
    require(b['source']==a['index'].rsplit('/',1)[0]+'/'+b['document'] and a['instance'].replace('_htm.xml','.htm')==b['document'],'document path')
    return dict(a,source=b['source'],index_bytes=b['index_bytes'],original_check=c,
        filing_date_policy='use_index_keep_notes_discrepancy' if a['filing_date_conflict'] else 'index_confirmed',
        archive_period_differs=a['archive_period']!=a['period_end'].replace('-',''),market='XNAS',eligible=False,tradeable=None)
def covers(src):
    obs=src.read(BASE/'observations.json',OBS)
    indices=src.read(BASE/'index-facts.json',INDEX)
    for key,h in obs['sources'].items():
        require(key.startswith('results/'),'notes root')
        src.pin(ROOT/key[8:],h)
    results=[]
    for a in obs['rows']:
        b=only((x for x in indices['rows'] if x['accession']==a['accession']),'index key')
        c=b['cover_render']
        require((c is None)==(a['accession'] in LOCAL),'evidence mode')
        if c is None:c=lookup(src,a,b)
        results.append(classification(a,b,c))
    require(len(results)==len(indices['rows'])==len({a['accession'] for a in results})==10,'cover denominator')
    return results
if __name__=='__main__':
    storage()
    src=Sources()
    r=covers(src)
    print('filings',len(r),'local',sum(v['original_check']['scope']=='local_inline_xbrl' for v in r),
          'notes excluded',sum(v['other_note_contexts'] for v in r),'same symbol notes',sum(v['same_symbol_notes'] for v in r),
          'filed discrepancies',sum(v['filing_date_conflict'] for v in r),'period discrepancies',sum(v['archive_period_differs'] for v in r))
