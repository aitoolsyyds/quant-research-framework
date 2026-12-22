"""B06. Track evidence families per frozen unit and deduplicate assertions by original disclosure."""
from pathlib import Path
import csv,sqlite3,json,sys
from decimal import Decimal
from collections import Counter,defaultdict
from center import M,V,guard,sha,read,check,external_output_lock
from governance import WORK,RULE,PLAN,QUEUE,DB
from evidence import acquisition,save_new,commit
from normalize import connect
from quote_check import checked_manifest
from precision_units import OUT as UNITS,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'证据来源和冲突'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='逐项注明哪些检验只重算本来源，哪些带外部参照。按原始申报折叠同一事实的多次呈现。',
 范围='冻结 Q01 至 Q22 全部任务、原有核验回执、股票与基金的候选行情参照及 44 行 132 项财报候选。新增更正另核。',
 业务边界='表或分区具有外部参照，不证明其中任一行已经独立核实。不同提交版本、期间、币种、证券类别、上下游不能按值拼接。',
 输入='冻结分区、任务登记、原始供应商快照、申报原件、报价参照、逐字段复核和单位约束。',
 输出='逐项主输入、回执和证据类别，原始提交与结构化标签复核的关联，冲突候选原始键与未决条件。',
 判断规则='同次申报的表面文本、XBRL、结构化提取和多路程序均按同一申报号。Kibot 各种复权口径只计一个渠道，未知上游禁止视作独立。',
 核验依据='按冻结队列和 SQLite 校验实际证据，核原包与标准化分区、原件哈希、候选记录原值和主键。保留冲突各方。',
 容差='文件、键、原始数值及十进制解析精确一致。业务容差和谁可信需另验，不把口径数量当票数。',
 异常分类='单一供应商复读、技术复算、外部候选证据、来源同源、覆盖缺口、同披露展示冲突、版本待核分别标记。',
 修复方法='按原件及准确版本核对主体、时间、单位、列、标签、修订和实际到达。处理错先修程序，来源冲突保留并逐键复审。',
 修复边界='无明确原始证据与下游复核时，程序一致或来源多数均不触发更正。不能从一个样例给整分区分配等级。',
 关联影响='B05、B06、B07、Q01 至 Q22，尤其原始财报和重述、历史身份、行情及后续研究用途。',
 独立验收='按完整主键从原分区重新取值，校验两路标签金额和同一来源归属。逐项核证据类型，未知类型停止归类。',
 失败恢复='按版本单独输出，摘要或工作项变化后重核。来源待确认时沿用限制，不改既有原始证据。',
 完成条件='全部检查有来源与限制登记。上游独立性、冲突裁决与逐行对照缺口未解决前仅部分。')
# Candidate channels describe the receipt as a whole, never all rows in that receipt.
ROUTES={
 '下载或内部比较':'Q01下载完整性 主键回读 历史对账 原包应有复核 市场复核 等式及日期核验 键级行情复核 日期适用性复核',
 '内部推导与依赖':'拆股基准核对 时间和依赖证据 每日基本面 独立双向金额复核 独立复算回读 统计末日核对 身份核对',
 '历史身份或日历线索':'原始日期位图复核 证券历史核验 事件日期覆盖',
 'SEC申报体系':'候选逐字段核验 公司事件核验 内部人核验 原件对照及隔离更正 接收日期核对 机构申报覆盖 版本影响 申报版本影响 财报时点回查 资产负债核验',
 '报价候选Kibot':'行情交叉范围 独立交叉复核',
 '指数公告抽查':'成分独立核验'}
def register_units(tables):
    labels={name:kind for kind,names in ROUTES.items() for name in names.split()}
    check(sha(QUEUE)==read(PLAN)['artifacts'][QUEUE.name],'queue')
    with QUEUE.open(encoding='utf-8-sig') as f:queue={r['id']:r for r in csv.DictReader(f)}
    with sqlite3.connect(DB.as_uri()+'?mode=ro',uri=True) as d:
        rows=d.execute("select id,spec,state,evidence from work_units where version=? and id like 'Q%' order by id",(RULE,)).fetchall()
        refs=set(d.execute("select kind,path,digest from evidence_files where version=?",(RULE,)).fetchall())
    files={t:checked_manifest(t,tables) for t in tables}
    check(len(queue)==len(rows) and len({x['parent'] for x in queue.values()})==22,'work population')
    joined={}
    docs={}
    stats=Counter()
    for i,s,status,ptr in rows:
        spec=json.loads(s)
        ref=json.loads(ptr)
        t=spec['dataset']
        key=spec['input']
        p=Path(ref['path'])
        check(queue[i]==spec and files[t][key]==spec['expected_sha256'] and
           (i,str(p),ref['sha256']) in refs and p.stem in labels,'unclassified evidence '+p.name)
        if p not in docs:
            check(sha(p)==ref['sha256'],'receipt digest')
            docs[p]=read(p)
        check(docs[p]['states'][i]==status and docs[p]['plan']==sha(PLAN) and docs[p]['snapshot']==V,'receipt scope')
        label=labels[p.stem]
        stats[label]+=1
        joined[i]=dict(dataset=t,partition=spec['partition'],input=key,digest=files[t][key],
            vendor=tables[t]['sha256'],proof=ref,scope=label,receipt_state=status,
            independent_rows=None,permission='UNVERIFIED',eligible=False)
    check(set(labels)=={p.stem for p in docs},'receipt taxonomy')
    return files,joined,docs,stats

def financial(d,files,record):
    raw=record['fields']
    check(record['formal_changes']==0 and len(raw)==132,'prior set')
    for k,obj in record['files'].items():
        check(sha(Path(obj['path']))==obj['sha256'],'original filing '+k)
    d.read_parquet(list(files),hive_partitioning=False).create_view('reports')
    d.execute('create temp table selected(ticker varchar,dimension varchar,date varchar,reportperiod varchar)')
    keys={tuple(x['key']) for x in raw}
    d.executemany('insert into selected values(?,?,?,?)',sorted(keys))
    q=d.execute('select ticker,dimension,date,reportperiod,assets,liabilities,equity from reports join selected using(ticker,dimension,date,reportperiod)').fetchall()
    check(len(keys)==len(q)==44 and len(set(row[:4] for row in q))==44,'candidate rows')
    vendor={(row[:4],k):v for row in q for k,v in zip(('assets','liabilities','equity'),row[4:])}
    combined=defaultdict(list)
    states=Counter()
    for f in raw:
        pk=tuple(f['key'])
        check(Decimal(vendor.pop((pk,f['field'])))==Decimal(str(f['old'])),'vendor amount '+repr(pk))
        check(f['accession'] in record['files'] and not f['published'] and f['eligibility']=='HOLD','uncontrolled release')
        identity=(f['accession'],pk[3],f['tag'],f['field'],f['unit'])
        code=f['recheck']
        states[code]+=1
        tag=f['tag_values']
        if code in ('ORIGINAL_TAG_MATCH','DISPLAY_TAG_CONFLICT'):
            check(len(tag)==2 and all(len(x)==1 for x in tag),'source values')
            first,second=(Decimal(x[0]) for x in tag)
            check(first==second and (first==Decimal(str(f['candidate'])))==(code=='ORIGINAL_TAG_MATCH'),'reader disagreement')
        combined[identity].append(dict(key=f['key'],raw=f['old'],candidate=f['candidate'],assessment=code,
            values=tag,accepted=f['accepted'],known_from=f['known_from'],eligible=False))
    check(not vendor and states==record['counts'],'scope')
    records=[]
    for k,items in sorted(combined.items()):
        records.append(dict(accession=k[0],period=k[1],tag=k[2],field=k[3],unit=k[4],
           source=record['files'][k[0]]['sha256'],uses=items,upstream_family='SEC',eligible=False))
    return records,dict(rows=len(keys),fields=len(raw),filings=len(record['files']),reference_groups=len(records),
        field_states=dict(states),conflict_groups=sum(any(u['assessment']=='DISPLAY_TAG_CONFLICT' for u in g['uses']) for g in records))
def run(register):
    guard(OUT,2<<30)
    tables=acquisition()['tables']
    files,linked,receipts,stats=register_units(tables)
    def one(name):
        r,=[v for p,v in receipts.items() if p.stem==name]
        return r
    with connect() as d:
        links,review=financial(d,files['fundamentals'],one('候选逐字段核验'))
    prices={}
    for t,x in one('行情交叉范围')['totals'].items():
        check(t in ('stocks','funds') and x['rows']==tables[t]['rows'] and
            0<=x['three_exact']<=x['all_three']<=x['rows']-x['no_mode']<=x['rows'],'price coverage')
        prices[t]=dict(total=x['rows'],no_mode=x['no_mode'],at_least_one=x['rows']-x['no_mode'],
            three_modes=x['all_three'],all_exact=x['three_exact'],channels=1,independence='UNVERIFIED')
    check(set(prices)=={'stocks','funds'},'incomplete quote scope')
    unit=UNITS/'单位验收.json'
    check(read(unit)['states']=={'B05':'PARTIAL'} and not read(unit)['eligible'],'precision')
    OUT.mkdir(parents=True,exist_ok=True)
    binding=save_new(OUT/'范围.json',dict(program=sha(SCRIPT),version=RULE,snapshot=V,plan=sha(PLAN),
        policy=POLICY,scopes=ROUTES,units=sha(unit),queue=sha(QUEUE)))
    index=save_new(OUT/'逐项证据来源.json',linked)
    facts=save_new(OUT/'候选同源归集.json',links)
    receipt=OUT/'来源验收.json'
    h=save_new(receipt,dict(binding=binding,version=RULE,snapshot=V,plan=sha(PLAN),states={'B06':'PARTIAL'},
        tasks=len(linked),receipts=len(receipts),scopes=dict(stats),index=index,financial=facts,review=review,
        prices=prices,eligible=False,changes=0,limits=['证据类别只描述回执整体。没有独立证明条数的项保留未知。',
        '按申报号、期间、标签、字段和单位列出同源引用，主体与上下文仍逐条核对，不合并数值。']))
    if register:commit({'B06':('PARTIAL',receipt)})
    print(receipt,h,len(linked),len(receipts),review,prices)

if __name__=='__main__':
    with external_output_lock(M/'核验证据来源.lock'):run('--register' in sys.argv)
