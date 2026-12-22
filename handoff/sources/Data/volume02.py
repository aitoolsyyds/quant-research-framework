"""Exact v1 bridge from vendor volume text to split-adjusted shares; never infer tradable share counts."""
from receiver02 import *
from decimal import Decimal,localcontext
import re
CONFIG='f5cd5acba19b6b158c24f72b2b3933c086e0d9f50362507fcd73786be31596ec'
AFTER='eebe50d39191c4b6d10ba020539e4471773633d956e2b5494af3f1ff942df3ed'
UNIT='split_adjusted_shares'
def wire(text,unit=UNIT):
    require(type(text)==str and 0<len(text)<=64 and unit==UNIT,'missing or wrong unit')
    parts=re.fullmatch(r'([0-9]{1,28})(?:\.([0-9]{1,28}))?(?:[Ee]([+-]?[0-9]{1,2}))?',text,re.ASCII)
    require(parts and abs(int(parts[3] or '0'))<=28,'unsupported quantity')
    original=Decimal(text)
    ordinary=format(original,'f')
    require(original.is_finite() and original>=0 and Decimal(ordinary)==original and
            re.fullmatch('[0-9]+(?:[.][0-9]+)?',ordinary),'non-exact conversion')
    return ordinary
def process(src,db,meta,prev,lane,files,scope):
    line=src.read(ARCHIVE/(lane+'.json'),meta['files'][lane+'.json'])['observations']
    base=src.read(ARCHIVE/(lane+'-keys.json'),meta['files'][lane+'-keys.json'])['records']
    expected={x['id_sha256'] for x in base if x.get('prior_single')}
    edge=line['required_price_days']
    table(db,'pool',Z/'开发段固定名单.parquet','sha256(sid) h,ticker','where lane=? and d=? and not outlier',[lane,DATES[lane]])
    items=db.execute('''select h,date,volume from pool join read_parquet(?) using(ticker)
       where date in (select unnest(?)) and h in (select unnest(?)) order by 1,2''',[files,edge,sorted(expected)]).fetchall()
    mapped=[]
    lookup={}
    tiny=set()
    bad={}
    counts=Counter()
    flags={}
    for h,day,original in items:
        x=wire(original)
        state=quality(original)
        require(quality(x)==state and state in ['integer','fractional','zero'],'bridge state')
        num=Decimal(original)
        if state!='integer':bad.setdefault(h,[]).append([day,state])
        types=[]
        if num==0:types.append('zero')
        if 'e' in original.lower():types.append('exponent')
        if 0<num<1:types.append('below_one_unit')
        if state=='fractional':types.append('fractional')
        if 'below_one_unit' in types:tiny.add(h)
        counts.update(types)
        if types:flags.setdefault(h,[]).append([day,types])
        lookup.setdefault(h,[]).append(day)
        mapped.append([h,day,original,x,UNIT])
    require(set(lookup)==expected and all(d==edge for d in lookup.values()),'order or scope')
    require(bad==prev['volume'][lane]['diagnostic_id_keys'],'previous exception misattribution')
    config=scope['expected'][lane]
    require(len(items)==config['cells'] and len(lookup)==config['old_numeric'] and counts['exponent']==config['scientific_cells'],'shape changed')
    if lane=='short':
        k=one(key for key,rows in flags.items() if any('exponent' in r[1] for r in rows))
        require(len(flags[k])==11 and all('exponent' in r[1] and 'below_one_unit' in r[1] for r in flags[k]),'notation')
    return dict(keys=len(expected),cells=len(items),dates=edge,original_and_wire_digest=sha(encode(mapped)),counts=dict(counts),
        below_one_unit_keys=len(tiny),positive_exact_decimal_keys=sum(not any('zero' in r[1] for r in flags.get(h,[])) for h in expected),
        review=flags,signal_qualified=0,eligible_as_raw_shares=False,unit=UNIT)
def negative():
    rejects=['',' ',None,1,True,'-0','+.25','4.','-1','1,234','1.2.3','1e-99','1e+29','1e123456789',' 1','2 ',
                  '1/2','NaN','Infinity','二','３','1_000','\n','0x1','-0.01','0.1e3.2']
    for x in rejects:
        try:wire(x)
        except ValueError:continue
        raise AssertionError('invalid value accepted')
    for unit in ['unadjusted_shares','shares','USD',None]:
        try:wire('0.2',unit)
        except ValueError:continue
        raise AssertionError('wrong units')
    for precision in [6,28,34]:
        with localcontext() as ctx:
            ctx.prec=precision
            for original,plain in [('1.12e-05','0.0000112'),('1.2300E+02','123.00'),('0.10','0.10'),('0','0'),
              ('1.0000000000000000000000001','1.0000000000000000000000001')]:require(wire(original)==plain,'rounding')
    return dict(invalid_lexemes=len(rejects),unit_mismatch=4,precision_cases=15,real_values_written=False)
def run():
    personal_checks()
    src=Sources()
    src.code('volume02.py')
    src.code('receiver02.py')
    scope=src.read(DATA/'volume-scope-v1.json',CONFIG)
    prev=src.read(DATA/'readback-risk-v2-01.json',AFTER)
    meta=src.read(ARCHIVE/'manifest.json',HIST)
    cfg,sessions,dm,dp,files,times,_=get_sources(src)
    src.pin(DEFS,dm['sources']['results/'+str(DEFS.relative_to(ROOT))])
    basis=one(v for v in readcsv(DEFS) if v['table']=='stocks' and v['indicator']=='volume')
    require('Split Adjusted' in basis['title'] and basis['unittype']=='numeric','declared units')
    db=duckdb.connect(':memory:',config={'threads':1,'memory_limit':'400MB','max_temp_directory_size':'0B','temp_directory':str(DATA/'tmp')})
    try:report={lane:process(src,db,meta,prev,lane,files[-2:] if lane=='long' else files[-1:],scope) for lane in DATES}
    finally:db.close()
    out=dict(schema='02-exact-quantity/1',inputs=src.pins,lines=report,tests=negative(),receiver_confirmed=False,tradeability_proven=False,
        hash_definition='SHA-256 over UTF-8 JSON without ASCII escaping or spaces, one trailing LF. Nested arrays ordered by original SHA-256(sid) ascending then session ISO date. Each array is [id_sha256, day, original_volume_text, full_fixed_decimal_text, split_adjusted_shares].',
        purpose='verification of exact lexical conversion only. No inferred unadjusted quantities, signal grant, positions or public use.')
    verify_sources(src.pins)
    path=DATA/'volume-check.json'
    with locked(MVP,True):
        if not path.exists():put(path,encode(dict(out,checked=utc())))
        actual=json.loads(path.read_bytes())
        actual.pop('checked')
        require(actual==out,'volume receipt drift')
    print(digest(path),[(k,q['counts'],q['below_one_unit_keys'],q['positive_exact_decimal_keys']) for k,q in report.items()])
if __name__=='__main__':run()
