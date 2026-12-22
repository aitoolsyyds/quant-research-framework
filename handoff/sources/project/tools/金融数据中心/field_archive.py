"""A06 / B01. Lossless dictionary, code lists, local labels, and explicit gaps."""
from center import M,O,V,S,guard,read,check,sha,external_output_lock
from governance import WORK,RULE,PLAN,SNAP,FIELDS,bind
from evidence import acquisition,commit,save_new
from field_names import label
from normalize import connect
from pathlib import Path
import sqlite3,re,csv,zipfile,io

def annotate(f):
    t,c=f['table'],f['field']
    r=f['source']
    description=r['description']
    unit=r['unittype']
    reports=re.search(r'\bto (\d+) decimal places?\b',description,re.I)
    mentions=re.findall(r'\[([^\[\]]+)\]',description)
    scale={'USD millions':1000000,'unit thousands':1000}.get(unit)
    if unit.startswith('USD'):currency='USD'
    elif unit.startswith('currency'):currency='须取得对应期间报告币种'
    else:currency=None
    role=None
    if t=='fundamentals' and mentions:role=mentions[0]
    if t in ('daily','metrics','holdings_investor','holdings_ticker'):role='供应商指标或汇总'
    if t in ('stocks','funds') and c in ('open','high','low','close','volume','closeadj'):role='供应商调整值'
    if c=='ticker':relation='按表及有效时段映射永久身份，代码不可单独跨期拼接'
    elif c=='investorid':relation='机构持仓与机构主档，须核实对应期间'
    elif c in ('contraticker','relatedtickers'):relation='关联代码仅供检索，不证明证券连续性'
    elif c=='eventcodes':relation='descriptions.eventcodes'
    elif t=='actions' and c in ('value','action'):relation='descriptions.actiontypes'
    else:relation=None
    return dict(table=t,field=c,zh=label(t,c),official=r,sql=f['declaration'],primary=f['key'],
        origin='title_only' if not description else 'description_and_title',unit=unit,
        multiplier_to_base=scale,currency=currency,reported_decimals=int(reports[1]) if reports else None,
        comparison_tolerance=None,precision_policy='保留原字符串，未核实舍入方法和比较口径前禁止容差放行',
        raw_or_derived_hint=role,official_mentions=mentions,possible_relation=relation,
        blank_policy='保留空白。主键空白按具体业务核实' if f['key'] else '缺失、默认值及不适用待核，禁止替换为零',
        timestamp_policy='仅日期，不推定公告时分、时区或实际可用时间' if unit.startswith('date') else None,
        timezone=None,source_version=V,quality='P',rules_to_review=f['rules'],use='元数据检索，未开放研究用途')

def review():
    guard(WORK)
    plan=read(PLAN)
    proof=acquisition()
    inv=read(SNAP)
    check(plan['binding']==bind() and sha(FIELDS)==plan['artifacts'][FIELDS.name],'version drift')
    directory=S/'13_原始字段与接口定义/目录.json'
    check(sha(directory)==proof['catalog'],'catalog drift')
    archive=Path(inv['descriptions']['path'])
    check(sha(archive)==proof['tables']['descriptions']['sha256'],'dictionary archive')
    with zipfile.ZipFile(archive) as z,z.open(z.namelist()[0]) as stream:
        raw=list(csv.DictReader(io.TextIOWrapper(stream,encoding='utf-8-sig',newline='')))
    source={(r['table'],r['indicator']):r for r in raw}
    check(len(source)==len(raw)==proof['tables']['descriptions']['rows'],'dictionary duplicates')
    fields=read(FIELDS)
    original={(f['table'],f['field']):f['source'] for f in fields}
    check(original=={k:r for k,r in source.items() if k[0] in inv},'field definitions changed')
    check(all(r['title'] and r['unittype'] for r in original.values()),'missing title or unit')
    extras=[r for r in raw if r['table'] not in inv]
    check({r['indicator'] for r in extras if r['table']=='TABLE-DESCRIPTIONS'}==set(inv),'table codes')
    schema={}
    for t,item in inv.items():
        ddl=item['schema']
        # Execute only the frozen single CREATE TABLE declaration on a disposable in-memory SQLite connection.
        statement=re.search(r'CREATE TABLE IF NOT EXISTS "'+re.escape(t)+r'"\s*\(.*?\n\);',ddl,re.S)
        check(statement is not None,'DDL form '+t)
        with sqlite3.connect(':memory:') as sql:
            sql.execute(statement.group())
            info=sql.execute('pragma table_info("'+t+'")').fetchall()
        check([r[1] for r in info]==item['fields'],t+' columns')
        declarations={r[1]:r[2]+(' NOT NULL' if r[3] else '') for r in info}
        check(declarations=={f['field']:f['declaration'] for f in fields if f['table']==t},t+' types')
        pk=[r[1] for r in sorted(info,key=lambda r:r[5]) if r[5]]
        check(not pk or pk==item['pk'],t+' primary key')
        check({c for c in item['fields'] if source[t,c]['isprimarykey']=='Y'}==set(item['pk']),t+' vendor key')
        schema[t]=dict(endpoint=item['endpoint'],years=item['years'],ddl=ddl,fields=item['fields'],
              primary_key=item['pk'],key_source='DDL + descriptions' if pk else 'descriptions',raw_sha256=proof['tables'][t]['sha256'])
    candidates=read(O/'05_检索与数据接口/候选目录.json')
    with connect() as db:
        db.execute(f"""attach '{candidates['path']}' as src (read_only)""")
        query=db.execute('select * exclude (_quality,_snapshot) from src.candidate.descriptions')
        names=[c[0] for c in query.description]
        rows=[dict(zip(names,r,strict=True)) for r in query.fetchall()]
        check(len(rows)==len(raw) and {(r['table'],r['indicator']):r for r in rows}==source,'dictionary data drift')
    archive_dir=WORK/'字段和接口'
    archive_dir.mkdir(exist_ok=True)
    dictionary=[annotate(f) for f in fields]
    missing=[f['table']+'.'+f['field'] for f in dictionary if f['origin']=='title_only']
    check(all(k.startswith('descriptions.') for k in missing),'new missing definition')
    files={}
    for name,obj in [('接口和原始结构.json',dict(catalog=read(directory),tables=schema)),
                    ('字段释义.json',dictionary),('表说明和代码.json',extras)]:
        files[name]=save_new(archive_dir/name,obj)
    receipt=archive_dir/'字段回读.json'
    report=dict(snapshot=V,version=RULE,plan=sha(PLAN),states={'A06':'VERIFIED','B01':'PARTIAL'},
        program=sha(Path(__file__)),labels=sha(Path(__file__).with_name('field_names.py')),
        files=files,definitions=len(dictionary),table_count=len(schema),supplement=len(extras),source_sha256=sha(archive),
        source_title_only=missing,decimal_places_explicit=sum(f['reported_decimals'] is not None for f in dictionary),
        limits='A06 仅验收离线接口、结构、单位、原文及完整条目。6 个字典自身字段只有标题，无官方说明正文。B01 逐项适用性、业务定义、数值精度、时点和缺值原因仍待验证，所有字段为 P。')
    save_new(receipt,report)
    commit({u:(s,receipt) for u,s in report['states'].items()})
    print(report['states'],len(dictionary),len(extras),report['decimal_places_explicit'],missing)

if __name__=='__main__':
    guard()
    with external_output_lock(M/'字段盘点.lock'):review()
