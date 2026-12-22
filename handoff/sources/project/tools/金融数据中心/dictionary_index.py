"""B01 versioned dictionary. Metadata coverage and business eligibility are independent."""
import argparse,csv
from collections import Counter,defaultdict
from pathlib import Path
from center import V,M,read,sha,guard,check,external_output_lock
from governance import PLAN,SNAP,FIELDS,QUEUE,CONFIG,RULE,WORK
from evidence import save_new
from precision_units import OUT as PRECISION
SCRIPT=Path(__file__)
OUT=WORK/'字段字典逐项绑定'/sha(SCRIPT)[:16]
SCOPE=OUT/'绑定.json'
BOOK=OUT/'字段字典.json'
GAPS=OUT/'定义与适用性缺口.json'
OLD=WORK/'字段和接口/字段回读.json'
LABELS=OLD.parent/'字段释义.json'
SCHEMA=OLD.parent/'接口和原始结构.json'
CODES=OLD.parent/'表说明和代码.json'
PROFILE=PRECISION/'字段精度约束.json'
UNIT=PRECISION/'单位验收.json'
POLICY=dict(目标='B01 逐表逐字段登记，未核实定义单列，适用规则另验。',范围='20261213-r1 全部 14 表、303 列、82 个附加条目及 255 分区的任务引用。',业务边界='登记完整性只支持字典检索，官方有正文也不意味着字段已经独立验真或可用。',输入='原始 ZIP、冻结结构、供应商 descriptions、中文标签、逐列精度与质量子任务。',输出='按表名和字段名组成唯一键的字典、来源定义及缺口引用，保留数据、程序、规则版本。',判断规则='按实际 CSV 表头、DDL、主键顺序、字段位置、单位、精度及任务表双向核对。标题和说明分列。无明示定义不推断为正式定义。',核验依据='供应商快照、归档字段回读和精度证据。仅记录文档指向，公式、时区、正式身份与适用性独立核验。',容差='字节、身份、位置、字段及计数精确一致。数据比较容差未授权。',异常分类='无说明正文、语境歧义、单位冲突、默认零、缺值、时点和业务定义未核。',修复方法='依据冻结原件新增版本并复验受影响字段，保留来源原文和历史指针。',修复边界='不修改原始数据、旧回执、冻结规则和研究资格。',关联影响='B02–B07、Q01–Q22、正式库与字段调用。',独立验收='独立读取原始压缩包表头、描述原文、DDL、任务库与原有精度凭证。测试漏项、混表、主键、歧义、漂移、单位和越权。',失败恢复='新目录独立重建。证据变化停止登记。',完成条件='每表每列恰好一条且能定位原始证据，全部未核定义和业务缺口可检索，原文和代码未丢失。',持续维护='数据、计划、字段或解释变更时沿用历史版本，按差异重建及重新核验。')
TIME={
'descriptions':'快照元数据，不能作为历史事实',
'tickers':'所见证券主档，证券类型、交易所与上市资格须用有效区间及已知时间重建',
'stocks':'行情交易日，需按市场时区核收盘与实际到达',
'funds':'基金价格观察日，需核交易与估值频率、实际到达',
'fundamentals':'按 dimension 分开。AR 日期为申报日，MR 日期为报告期末。均须按实际可用与修订时间截断',
'daily':'估值交易日，成分输入须分别满足可用截止',
'actions':'公司行动日，另核公告、除权、生效与对价',
'events':'事件申报日，另核接收与实际披露时刻',
'insiders':'申报日，另核交易日、申报接收、修订和脚注',
'holdings':'季度末持仓，另核申报接收、公开与修订',
'holdings_investor':'机构季度末汇总，回到当时已披露的逐项持仓',
'holdings_ticker':'证券季度末汇总，回到当时已披露的逐项持仓',
'sp500':'指数行动日，另核公告日和成分有效区间',
'metrics':'行情观察日，回看窗口须核交易日历、复权和可用时点'}
ISSUES={'descriptions.table':'官方说明举例涉及 ticker，此表还包含代码组，不能将每一项解释为数据表。',
 'fundamentals.de':'标题写债务权益比，说明引用负债和权益。负债与有息债务口径须复核。',
 'insiders.transactionvalue':'单位声明与数量乘单价的独立复算存在冲突，禁止统一乘以一百万。',
 'actions.value':'按 action 逐类确定单位、比例和不适用条件。',
 'fundamentals.price':'说明明确按拆股调整，不含现金分红，不能直接与总回报收盘价互换。'}
def inputs():
    paths=[PLAN,SNAP,FIELDS,QUEUE,CONFIG,OLD,SCHEMA,CODES,LABELS,PROFILE,UNIT]
    data=read(PLAN);check(data['artifacts']=={p.name:sha(p) for p in [CONFIG,FIELDS,QUEUE]},'冻结任务')
    check(sha(OLD)=='3b594be071eced183e6997815da28772771951a0ef31bf6a1160f4d668c61367' and
          sha(UNIT)=='5dcd4e403458d0cf8f2e6ff1ad4488e146213629d951371f2761c79bc66b4dc6' and
          read(UNIT)['fields']==sha(PROFILE) and read(UNIT)['plan']==read(OLD)['plan']==sha(PLAN)
          and read(OLD)['files']=={p.name:sha(p) for p in [LABELS,SCHEMA,CODES]},'元数据')
    return dict(policy=POLICY,program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),files={str(p):sha(p) for p in paths},eligible=False)
def role(t,c,row):
    if t=='descriptions':return '供应商字段或代码元数据'
    if t=='tickers':return '供应商主档属性'
    if c=='lastupdated':return '供应商更新时间，禁止作为历史首次可用时间'
    if row['primary']:return '来源记录键'
    if t=='fundamentals':
        if c=='gp':return '毛利，说明以营业收入减营业成本定义，使用前区分报表直接值与推导值'
        if row['raw_or_derived_hint']=='Metrics':return '供应商财务指标，推导规则单独验证'
        return '财报或证券信息，按披露、重述及期间分别核实，直接值与推导值未裁定'
    if t in ('stocks','funds'):
        return '交易所未调整收盘价，仍待独立核实' if c=='closeunadj' else '供应商调整的行情，调整范围以该字段原文为准'
    if t in ('holdings_ticker','holdings_investor'):return '按机构或证券逐季汇总，须核持仓明细'
    if t in ('metrics','daily'):return '供应商行情或估值指标，窗口与输入待核'
    return '供应商事件或申报字段，来源及推导过程待核'
def links(t,c):
    if c in ('ticker','contraticker','relatedtickers') and t!='tickers':
        return ['tickers.ticker','tickers.permaticker','tickers.table']
    if c=='investorid':return ['holdings_investor.investorid' if t=='holdings' else 'holdings.investorid']
    if c in ('eventcodes','action','value') and t in ('actions','events'):return ['descriptions.table','descriptions.indicator']
    if t in ('holdings_ticker','holdings_investor') and c not in ('date','ticker','name','investorname'):
        return ['holdings.date','holdings.securitytype','holdings.investorid','holdings.ticker','holdings.units','holdings.value']
    return []
def generate():
    guard(OUT,2<<30);OUT.mkdir(exist_ok=True,parents=True)
    cfg=inputs();key=save_new(SCOPE,cfg);schema=read(SCHEMA)['tables']
    typed={(r['table'],r['field']):r for r in read(PROFILE)}
    partitions=defaultdict(lambda:defaultdict(list))
    with QUEUE.open(encoding='utf-8-sig') as f:
        for row in csv.DictReader(f):partitions[row['dataset']][row['parent']].append(row['id'])
    cards={};issues={};count=Counter()
    for row in read(LABELS):
        t,c=row['table'],row['field'];name=t+'.'+c;raw=row['official'];p=typed[t,c];meta=schema[t]
        check(name not in cards and set(partitions[t])==set(row['rules_to_review']) and p['source_text']==raw,'字段绑定')
        profile=p['profile']['counts'];count[t]+=1
        default='value of 0' in raw['description']
        gap=['业务定义、适用规则及用途未独立验收']
        if row['origin']=='title_only':gap.append('供应商仅提供标题')
        if name in ISSUES:gap.append(ISSUES[name])
        if default:gap.append('供应商说明含默认零，区分真实零与未披露')
        if profile['blank']:gap.append('空值原因须逐项核对')
        if p['kind']=='number':gap.append('业务精度、舍入及比较容差未授权')
        issues[name]=gap
        cards[name]=dict(table=t,field=c,ordinal=meta['fields'].index(c),title_zh=row['zh'],official=raw,definition=row['origin'],
            type=row['sql'],unit=row['unit'],currency=row['currency'],scale_declared=p['declared_multiplier'],places_declared=p['declared_places'],
            auto_convert=False,tolerance=None,unit_conflict=p['unit_conflict_candidate'],profile=p['profile'],precision_evidence=p['lineage'],
            caution=p['unresolved'],primary=meta['primary_key'],key_position=meta['primary_key'].index(c) if row['primary'] else None,
            declared_foreign_keys=[],possible_links=links(t,c),link_policy='仅供定位，须另核主体、有效区间、版本与当时可用性。不可直接跨期拼接。',
            role=role(t,c,row),references=row['official_mentions'],reference_policy='供应商说明中的引用，不能认定为已验证公式或依赖方向',
            blanks=row['blank_policy'],possible_default_zero=default,time_basis=TIME[t],date_role=row['zh'] if p['kind']=='date' else None,
            timezone=None,timezone_policy='日历日期不补造时区或时分，历史时点另验',source=meta['raw_sha256'],endpoint=meta['endpoint'],
            snapshot=V,version=RULE,rules=row['rules_to_review'],definition_verified=False,eligible=False,usage='仅供字典检索与审计',
            concerns=gap)
    check(len(cards)==303 and len(count)==14 and set(ISSUES)<=cards.keys(),'覆盖')
    doc=dict(binding=key,fields=cards,partitions={t:dict(r) for t,r in partitions.items()},codes=read(CODES),
        counts=dict(count),eligible=False)
    digest=save_new(BOOK,doc)
    gaps=dict(binding=key,dictionary=digest,unverified=issues,title_only=[k for k,d in cards.items() if d['definition']=='title_only'],
        cautions=ISSUES,eligible=False)
    print(digest,save_new(GAPS,gaps),len(cards),len(gaps['title_only']))
    check(read(BOOK)==doc and read(GAPS)==gaps and cfg==inputs(),'回读')
def lookup(name):
    guard(OUT)
    from dictionary_check import PROOF
    proof=read(PROOF)
    check(read(SCOPE)==inputs() and sha(SCOPE)==proof['scope'] and sha(BOOK)==proof['dictionary'] and sha(GAPS)==proof['gaps'],'字典版本不可用')
    field=read(BOOK)['fields'].get(name)
    check(field is not None and field['eligible'] is False,'需精确表名.字段名')
    return field
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--field');args=p.parse_args()
    if args.field:
        import json
        print(json.dumps(lookup(args.field),ensure_ascii=False))
    else:
        with external_output_lock(M/'中心.lock'):generate()
