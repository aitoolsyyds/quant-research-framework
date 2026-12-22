"""Independent inline filing, raw CSV, quarterly roll-forward, non-application and rollback tests."""
import csv,io,zipfile,re,hashlib
from pathlib import Path
from collections import Counter
from decimal import Decimal,ROUND_HALF_UP
from xml.etree import ElementTree as ET
from center import M,V,guard,read,sha,external_output_lock,check
from governance import WORK,PLAN,RULE
from evidence import save_new
from filing_adtx import PROPOSAL,POLICY as BASE
from filing_case_sources import OUT as ZIP,REF
from normalize import connect
SCRIPT=Path(__file__)
OUT=WORK/'财报修正独立复核'/sha(SCRIPT)[:16]
PROOF=OUT/'ADTX.json'
POLICY=dict(BASE,独立验收='从独立下载的内联主件正文和结构化属性重算，以两版压缩包、全部实际月度输入列表、四季及年度校核。错版、错期、前值漂移、重复和越界更正均拒绝。')
def original(doc):
    main=Path(doc['primary']);acc=doc['filing'];base=main.with_name(acc+'.txt')
    check(sha(main)==doc['primary_hash']==read(main.with_suffix('.htm.json'))['sha256'] and sha(base)==doc['directory']['raw'],'原件')
    primary=base.read_bytes().split(b'<DOCUMENT>')[1].partition(b'<XBRL>')[2].partition(b'</XBRL>')[0].strip()
    payload,n=re.subn(rb'<script\b[^>]*></script>',b'',main.read_bytes(),flags=re.I)
    check(n==1 and primary==payload.strip() and b'<!DOCTYPE' not in primary and b'<!ENTITY' not in primary,'单件内容')
    root=ET.fromstring(primary)
    ctx,=[e for e in root.findall('.//{*}context') if e.get('id')=='c0']
    check(ctx.findtext('{*}entity/{*}identifier')==doc['cik']=='0001726711' and ctx.findtext('{*}period/{*}startDate')=='2025-01-01'
       and ctx.findtext('{*}period/{*}endDate')=='2025-03-31' and not ctx.findall('.//{*}segment') and not ctx.findall('.//{*}scenario'),'主体期间')
    tag={'Revenues':'revenue','CostOfRevenue':'cor','GrossProfit':'gp','OperatingExpenses':'opex','OperatingIncomeLoss':'opinc'}
    amounts={}
    for e in root.findall('.//{*}nonFraction'):
        if e.get('contextRef')!='c0':continue
        ns,concept=e.get('name').split(':')
        if ns!='us-gaap' or concept not in tag:continue
        measure,=[u for u in root.findall('.//{*}unit') if u.get('id')==e.get('unitRef')]
        check(measure.findtext('{*}measure')=='iso4217:USD' and len(measure)==1 and e.get('decimals')=='0'
          and e.get('format')=='ixt:num-dot-decimal' and e.get('scale')=='0' and e.get('sign') in (None,'-')
          and tag[concept] not in amounts,'币种或精度')
        amounts[tag[concept]]=int((e.get('sign') or '')+e.text.replace(',',''))
    check(amounts=={'revenue':1018,'cor':734,'gp':284,'opex':5608399,'opinc':-5608115} and
        all(int(doc['amounts'][k]['value'])==v for k,v in amounts.items()),'主件金额')
    text=' '.join(' '.join(root.itertext()).split())
    check(re.search(r'(?i)cost of goods sold for the three months ended March 31, 2025 and 2024 was \$\s*734 and \$\s*65,799',text)
        and 'Cost of goods sold 734 65,799 Gross loss 284 13,881' in text,'表内与另述')
    return amounts
def vendor(ref):
    p=Path(ref['path'])
    check(sha(p)==ref['digest'],'包变化')
    rows={}
    with zipfile.ZipFile(p) as z,z.open('fundamentals.csv') as f:
        header=next(csv.reader([f.readline().decode('utf-8-sig')]))
        for i,b in enumerate(f):
            if b'ADTX' not in b:continue
            values=next(csv.reader([b.decode()]))
            d=dict(zip(header,values,strict=True))
            if d['ticker']!='ADTX':continue
            key=tuple(d[k] for k in ('ticker','dimension','date','reportperiod'))
            check(key not in rows,'重复主键')
            rows[key]=(i,d)
    return rows
def ratio(gp,rev):
    return str((Decimal(gp)/Decimal(rev)).quantize(Decimal('.001'),rounding=ROUND_HALF_UP))
def apply(rows,items,snapshot):
    check(snapshot==V and len(items)==16,'版本或覆盖')
    copy={k:dict(v) for k,v in rows.items()}
    used=set()
    for c in items:
        key=tuple(c['key']);field=c['field']
        check(c['snapshot']==snapshot and c['eligible'] is False and c['effective'] is None and key in rows and
          field in ('cor','gp','opinc','grossmargin') and rows[key][field]==c['old'] and (key,field) not in used and
          key[0]=='ADTX' and key[1] in ('ARQ','ART') and c['old']!=c['new'],'键或前值')
        used.add((key,field));copy[key][field]=c['new']
    return copy
def run():
    guard(OUT,4<<30)
    doc=read(PROPOSAL)
    check(sha(PROPOSAL)=='3f6e4cbb4881ea1077219e4b43230e1c1558c86c9c328644c71b56e5b3d8fb50','候选版本')
    vals=original(doc)
    archives=read(ZIP/'范围.json')['files']
    old=vendor(archives['base']);latest=vendor(archives['snapshot'])
    items=doc['changes'];new={k:v for k,(_,v) in latest.items()}
    for c in items:
        k=tuple(c['key'])
        check(old[k][1][c['field']]==c['old'],'先前版本')
    edited=apply(new,items,V)
    changed={(k,f) for k in new for f in new[k] if new[k][f]!=edited[k][f]}
    check(len(changed)==16 and len({k for k,f in changed})==4,'越界')
    target=('ADTX','ARQ','2025-05-15','2025-03-31')
    check(all(int(edited[target][k])==v for k,v in vals.items()) and edited[target]['grossmargin']==ratio(vals['gp'],vals['revenue']),'直接更正')
    quarters=sorted((k for k in new if k[1]=='ARQ' and '2024-06-30'<=k[3]<='2025-12-31'),key=lambda k:k[3])
    check(len(quarters)==7 and quarters[3]==target,'季度序列')
    ties=[]
    for i in range(4):
        window=quarters[i:i+4]
        end=window[-1][3]
        for dim in (['ART','ARY'] if i==3 else ['ART']):
            k,=[t for t in new if t[1]==dim and t[3]==end]
            derived={f:sum(int(edited[v][f]) for v in window) for f in ('revenue','cor','gp','opinc','opex')}
            check(all(derived[f]==int(edited[k][f]) for f in derived) and
               ratio(derived['gp'],derived['revenue'])==edited[k]['grossmargin'],'跨季验算 '+str(k))
            ties.append(dict(key=list(k),window=[list(v) for v in window],values=derived))
    failures=0
    for rows,payload,snapshot in [(edited,items,V),(new,items,'OTHER'),(new,items[:-1],V),(new,[items[1],*items[1:]],V),
        (new,[dict(items[0],old='0'),*items[1:]],V),(new,[dict(items[0],key=['ADTX','MRQ','2025-03-31','2025-03-31']),*items[1:]],V),
        (new,[dict(items[0],eligible=True),*items[1:]],V),(new,[dict(items[0],field='assets'),*items[1:]],V)]:
        try:apply(rows,payload,snapshot)
        except ValueError:failures+=1
        else:raise ValueError('反例未拒绝')
    for c in items:edited[tuple(c['key'])][c['field']]=c['old']
    check(edited==new and failures==8,'回滚')
    meta=read(REF)
    check(all(sha(Path(p))==h for p,h in meta['months'].items()) and sha(Path(meta['fact']['path']))==meta['fact']['sha256'],'归档')
    with connect() as db:
        n,=db.execute("""select ordinal from read_parquet(?) where ticker=? and dimension=? and date=? and reportperiod=? and
            security_id=? and cor='-734'""",[meta['fact']['path'],*target,doc['security']]).fetchone()
        used=db.execute("""select observation_date from read_parquet(?) where security_id=? and exact is not null and route='ARQ'
          and list_contains(quarter_ordinals,?) order by 1""",[list(meta['months']),doc['security'],n]).fetchall()
        check([r[0] for r in used]==[v[0] for v in doc['uses']],'归档实际使用')
    result=dict(snapshot=V,version=RULE,program=sha(SCRIPT),policy=POLICY,plan=sha(PLAN),proposal=sha(PROPOSAL),filing=doc['filing'],
        original=vals,window=ties,source_rows={c['id']:[old[tuple(c['key'])][0],latest[tuple(c['key'])][0]] for c in items},
        changes_checked=len(changed),negative_tests=failures,rollback=True,monthly_uses=[x[0] for x in used],eligible=False,corrected=0,
        verified_scope='在隔离副本核对原申报、季度派生、三处滚动窗口和年度反例，未改写历史。保留附件计数、供应商时点和其余季度证据缺口。')
    OUT.mkdir(exist_ok=True,parents=True)
    print(save_new(PROOF,result),failures,len(changed),used)
    check(read(PROOF)==result,'回读')
if __name__=='__main__':
    with external_output_lock(M/'中心.lock'):run()
