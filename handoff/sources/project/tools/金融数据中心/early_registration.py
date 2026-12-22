"""Identify same-row ordinary share and venue evidence in legacy annual report covers."""
from early_material import (DOC,SRC,REPORT,load,extract,RAW,WORK,V,M,Path,read,sha,check,connect,guard,
                            external_output_lock,finish,POLICY as BASE,hashlib,re)
from review_amounts import clean
from collections import Counter
SCRIPT=Path(__file__)
OUT=WORK/'V2.2早期市场依据'/sha(SCRIPT)[:16]
RESULT=OUT/'登记行定位.json'
PROOF='948b597471fc1983a2f07ed6279a52649da1af73f3f6950412f21e5a065554c2'
POLICY=dict(BASE,目标='区分封面一行内同列的普通股和交易所与报告正文提及的交易所。主档只作为候选。',
 判断规则='只读取按申报包定位的年报主件。完整文本和网页保留原始摘要。去除主件包装与脚本后再比对，冲突不选。登记行需有12(b)范围及类别和交易所表头，分列普通股及单一交易所，混合类别和多行分开。',
 独立验收='第二种 HTML 解析、注册段及原始时钟和主件重取。按受理时刻只向前找最近一件，修订和缺件不越过。',
 业务边界='只确认原件文字。股类、公司连续性、可见时间与发生交易均需独立依据。持有代码并非注册。',
 输出='原件及去包装后的正文摘要、候选行原文及定位、分组和冲突。')
def strip(body):
    b=body.strip()
    if b.startswith(b'<DOCUMENT>') and b'<TEXT>' in b and b'</TEXT>' in b:
        b=b.split(b'<TEXT>',1)[1].split(b'</TEXT>',1)[0].strip()
    return re.sub(rb'(?is)<script\b[^>]*>.*?</script\s*>',b'',b)
def text(s):
    return clean(s).replace('®','').replace('™','').replace('–','-').replace('’',"'").lower()
def venue(s):
    plain=re.sub(r'name of (?:each )?exchange on which registered','',s)
    plain=' '.join(re.sub('[^a-z0-9]+',' ',plain).split())
    if re.fullmatch(r'(?:the )?nasdaq(?: (?:global|stock|market|select|capital|llc|inc|sm|exchange|the|nasdaq))*',plain):return 'NASDAQ'
    if plain in ('nyse','new york stock exchange','the new york stock exchange'):return 'NYSE'
    return 'OTHER_REVIEW'
def classify(title,market):
    if not re.search(r'\b(?:common|ordinary) (?:stock|shares?)\b',title):return 'NO_COMMON'
    if re.search(r'prefer|warrant|depositary|depository|units?|notes?|rights?|redeem|convertible|series|debentures?|bonds?|subscription|\bads\b|\badr\b',title):return 'PRODUCT_REVIEW'
    if re.search(r'\bclass\b(?!\s*[-:]*\s*(?:common|ordinary))',re.sub('title of (?:each )?class','',title)):return 'CLASS_REVIEW'
    if len(re.findall(r'\b(?:common|ordinary) (?:stock|shares?)\b',title))!=1:return 'MIXED'
    if re.search(r'\b(?:stock|shares?)\b',market.replace('stock market','').replace('stock exchange','')):return 'MIXED'
    return venue(market)
def scan(body):
    prefix=body[:180000].decode('utf-8','replace')
    prefix=re.sub(r'(?is)<!--.*?-->|<style\b.*?</style\s*>','',prefix)
    s=text(prefix)[:5800]
    cited=[]
    for i,m in enumerate(re.finditer(r'(?is)<tr\b[^>]*>(.*?)</tr\s*>',prefix)):
        if i>105:break
        cells=[text(x) for x in re.findall(r'(?is)<t[dh]\b[^>]*>(.*?)</t[dh]\s*>',m[1])]
        cells=[x.strip() for x in cells if x.strip()]
        value=' | '.join(cells)
        if not re.search(r'nasdaq|nyse|stock exchange|stock market|tsx',value):continue
        before=text(prefix[:m.start()])
        if len(before)>5300:break
        block=before[-2400:]+' '+value
        b=re.findall(r'12\s*\(\s*([bg])\s*\)',block)
        if not b or b[-1]!='b':continue
        head=bool(re.search(r'title of (?:each |the )?class',block) and re.search('name of (?:each |the )?exchange',block))
        kind=classify(*cells) if len(cells)==2 and head else 'REVIEW_LAYOUT'
        cited.append((i,len(cells),value[:640],kind))
    if len(cited)>1:label='MULTIPLE_ROWS'
    elif cited:label=cited[0][-1]
    elif re.search('nasdaq|nyse|stock exchange',s):label='TEXT_ONLY'
    else:label='NO_ROW'
    return label,cited
def run():
    guard(OUT,5<<30)
    with connect() as db:
        pins={str(SCRIPT):sha(SCRIPT)}
        load(db,pins,DOC,SRC,[('文件对照','docs')])
        load(db,pins,REPORT,PROOF,[('原件回读','vv'),('申报对应','ll')],False)
        q=db.execute
        c=q("""select d.*,vv.main_hash,vv.state0 from docs d join vv using(rel)
            where d.annual and d.inside0 is not null and vv.main_hash is not null order by d.rel""")
        cols=[k[0] for k in c.description]
        records=[];lines=[]
        for j,row in enumerate(c.fetchall(),1):
            r=dict(zip(cols,row));rel=r['rel']
            data=(RAW/rel).read_bytes()
            check(hashlib.sha256(data).hexdigest()==r['digest'],'文件变化')
            raw=extract(data,r)[0]
            check(hashlib.sha256(raw.strip()).hexdigest()==r['main_hash'],'主文变化')
            main=strip(raw)
            label,cited=scan(main)
            records.append((rel,hashlib.sha256(main).hexdigest(),len(cited),label,False))
            for i,n,val,kind in cited:lines.append((rel,i,n,val,kind,False))
            if j%200==0:print('登记文件',j,flush=True)
        for t,fields,items in [('scanned','rel stripped0 row_count label eligible',records),
                               ('line0','rel row0 width0 body0 kind eligible',lines)]:
            q('create temp table '+t+' as select '+','.join('unnest(?) '+k for k in fields.split()),[list(x) for x in zip(*items)])
        q("""create temp table summary0 as with f as (select cik,adsh,count(distinct stripped0) n0,
            count(distinct label) n1,min(label) claim from scanned join docs using(rel) group by 1,2)
            select ll.* exclude(eligible),n0,case when n0<>1 or n1<>1 then 'MAIN_CONFLICT' when issues>0 then 'HEADER_CONFLICT'
            else claim end outcome,false eligible from ll join f using(cik,adsh)""")
        check(q("select count(*),sum(sources),countif(eligible) from summary0").fetchone()==(780,795,0),'主件数')
        stats=dict(states=[list(x) for x in q("""select outcome,count(*),countif(hits>0),countif(inside0),
           countif(hits>0 and inside0) from summary0 group by 1 order by 1""").fetchall()],
           duplicates=list(q("""select countif(versions>1),countif(versions>1 and n0=1),countif(n0>1) from summary0""").fetchone()))
        finish(db,OUT,RESULT,[('封面回读','scanned','rel'),('登记行','line0','rel,row0'),('单件结论','summary0','cik,adsh')],pins,stats,POLICY)
if __name__=='__main__':
    with external_output_lock(M/'早期上市资料.lock'):run()
