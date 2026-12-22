"""B05. Bind field-specific representation and unit diagnostics without pricing or publishing."""
from collections import Counter
from pathlib import Path
from fractions import Fraction
import sys
from center import V,M,guard,sha,read,check,external_output_lock
from governance import WORK,RULE,PLAN,FIELDS
from evidence import acquisition,save_new,commit
from precision_scan import OUT as SCAN,POLICY as BASE
from precision_raw import OUT as RAW
from precision_match import OUT as MATCH
from fx_raw import OUT as FX
from fx_replay import OUT as REPLAY
from fx_joint import OUT as JOINT
from insider_unit import OUT as INS
from holding_precision_check import OUT as HOLD
from daily_intervals import OUT as DAILY,COLUMNS
SCRIPT=Path(__file__)
OUT=WORK/'逐字段单位与表示'/sha(SCRIPT)[:16]
POLICY=dict(BASE,目标='逐字段冻结精确表示、原始定义、经济口径、条件性换算、取整依据和缺证。',
 业务边界='解释文件内的数值，不证明经济含义。表示精度、显示位数、源头舍入、实证误差及适用容差独立。原始字面保持不变。',
 输入='原包精度、分区复核、字段字典、财报共同汇率、内部人金额、机构双向汇总、每日基本面区间报告。',
 输出='逐字段可追溯约束、金额来源与风险、未决事项。原始字段位置、空白、有效表示、指数值及复核数量分开。',
 核验依据='统一检查绑定、哈希、原包与分区的字段集合、记录数、维度、区间、独立程序与异常键。',
 判断规则='按字段原义处理。百万美元和千单位保留原始比例作为声明，遇单位冲突不转换。零、空、默认、未披露分别待判。',
 容差='原始标识、日期、无损表达零容差。经济值未验证舍入及口径时不赋允许误差。条件性最近单位半格仅作查错。',
 异常分类='语义与单位冲突候选、显示精度及格式差异、需复核换汇和浮点非精确。未经逐条独立裁决不签发经济值。',
 独立验收='复核两条技术路径全部统计，金额查已有独立计算，检验区间、半格和单位例外。上游不独立须显式记录。',
 完成条件='逐字段记录齐全、条件假设与证据分离，外部原件、单位、舍入与历史时点核实前 B05 仅部分。')
def diagnostic(f,kind,rate_fields):
    t,c=f['table'],f['field']
    notes=[]
    links=[]
    if kind!='number':
        notes.append({'date':'按原日历精确核对。无时刻和时区时禁止代入当天零点。',
              'flag':'保留 Y 或 N 原码及空值，不转真假默认值。',
              'text':'逐字保留，含标识前导零和空值。证券身份需历史关系。'}[kind])
    if f['origin']=='title_only':notes.append('只有标题，尚缺原始释义。')
    if t=='fundamentals' and kind=='number':
        if f['unit'].startswith('currency'):notes.append('按原币种和报告期间回查，不能用当前证券币种替代。')
        if c in rate_fields:
            links.append('fx')
            notes.append('按原始或重述期间分列。显示汇率与同报表共同区间只作相容性试验，核对实际汇率日和精度后再裁决。')
        if 'share' in f['unit'] or c.startswith('shares'):notes.append('核对拆股前后口径、股本类别、加权期间及摊薄定义。')
        if 'value of 0' in f['official']['description']:notes.append('供应方允许无来源时用零，零值要另核。')
    if t=='insiders' and kind=='number':
        if c in ('transactionshares','transactionpricepershare','transactionvalue'):
            links.append('insider')
            notes.append('核查逐件成交代码、原件列标题、币种、衍生品、合约乘数及脚注，不可按频率改值。')
        if c=='transactionvalue':notes.append('字典称百万美元，股数与单价量纲不支持普遍套用。禁止自动乘一百万。')
    if t.startswith('holdings') and kind=='number':
        links.append('holdings')
        notes.append('13F 原始金额和数量须核类别、版本及报告期。按机构与证券两个方向复核，汇总舍入相容不证明单项正确。')
    if t=='daily' and c in COLUMNS:
        links.append('daily')
        notes.append('总市值先取整与末步取整分开核算，报告期、股数和当时可用性均需另验。')
    if t=='actions' and c=='value':notes.append('逐个 action 区分金额、比例及不适用。禁止整列同一换算或舍入。')
    if t in ('stocks','funds','metrics') and kind=='number':
        notes.append('核对有效证券、交易日、拆股和分红调整口径。成交量可为复权小数，不转整股。')
    if f['unit'] in ('ratio','percent'):notes.append('核对分子、分母、频率及百分比定义，百分数与比例不得直接互换。')
    return notes,links

def prepare():
    scope=WORK/'字段和接口'
    paths=dict(dictionary=scope/'字段释义.json',metadata=scope/'字段回读.json',scan=SCAN/'全字段.json',
        precision=MATCH/'对账.json',raw=RAW/'全表.json',fx=JOINT/'共用区间.json',raw_fx=FX/'逐年汇总.json',
        replay=REPLAY/'汇率分区.json',insider=INS/'金额核对.json',holdings=HOLD/'独立双向金额复核.json',
        daily=DAILY/'全期复核.json')
    def link(path,h):
        check(sha(path)==h,'digest '+str(path))
        return read(path)
    r={k:read(p) for k,p in paths.items()}
    check(r['metadata']['plan']==sha(PLAN) and r['metadata']['files']['字段释义.json']==sha(paths['dictionary']),'definitions')
    b=link(MATCH/'绑定.json',r['precision']['binding'])
    check(b['program']==sha(SCRIPT.with_name('precision_match.py')) and b['scan']==sha(paths['scan']) and b['raw']==sha(paths['raw']),'profile')
    typed=link(SCAN/'范围.json',r['scan']['binding'])
    check(typed['inputs']==acquisition()['tables'] and typed['fields']==sha(FIELDS),'schema')
    check(link(RAW/'绑定.json',r['raw']['binding'])['baseline']==r['scan']['binding'],'baseline')
    rr=link(REPLAY/'绑定.json',r['replay']['binding'])
    check(link(JOINT/'绑定.json',r['fx']['binding'])['input']==sha(paths['replay']) and rr['source']==sha(paths['raw_fx']),'fx chain')
    check(r['raw_fx']['raw']==typed['inputs']['fundamentals']['sha256'] and
        r['fx']['review']==r['replay']['review'] and
        sum(r['fx']['states'].values())==r['raw_fx']['rows'],'rates')
    for name in ('replay','fx'):
        for part,h in r[name]['parts'].items():link(paths[name].parent/part,h)
    for k,p in [('holdings',HOLD/'规则与范围.json'),('daily',DAILY/'规则.json'),('insider',INS/'规则与范围.json')]:
        link(p,r[k]['binding' if k!='insider' else 'policy'])
    link(INS/'原包计算.json',r['insider']['raw'])
    check(r['insider']['resolution']=='UNIT_REVIEW_REQUIRED' and r['insider']['totals']['rows']==typed['inputs']['insiders']['rows'],'units')
    check(r['daily']['rows']==typed['inputs']['daily']['rows'] and r['daily']['fields']==r['daily']['rows']*len(COLUMNS),'daily')
    check(all(item['positions']==typed['inputs']['holdings']['rows'] for item in r['holdings']['counts'].values()),'holdings')
    return paths,r,typed,{c for pair in rr['pairs'] for c in pair}|{'fxusd'}

def run(register):
    guard(OUT,1<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    paths,r,typed,rates=prepare()
    cfg=save_new(OUT/'绑定.json',dict(program=sha(SCRIPT),plan=sha(PLAN),version=RULE,snapshot=V,policy=POLICY,
         inputs={k:dict(path=str(p),sha256=sha(p)) for k,p in paths.items()}))
    dictionary={(f['table'],f['field']):f for f in r['dictionary']}
    cards=[]
    counts=Counter()
    for t,fs in typed['typed'].items():
        p=MATCH/(t+'.json')
        check(sha(p)==r['precision']['fields'][t],'profile '+t)
        a=read(p)
        check(a['binding']==r['precision']['binding'] and list(a['fields'])==[f['name'] for f in fs],'column order')
        for spec in fs:
            c=spec['name']
            f=dictionary[t,c]
            entry=a['fields'][c]
            check(spec['unit']==f['unit'] and spec['places']==f['reported_decimals'] and f['sql']==spec['sql'],'definition')
            n=entry['counts']
            check(n['positions']==typed['inputs'][t]['rows'] and not n['bad'],'field status')
            notes,links=diagnostic(f,spec['kind'],rates)
            conflict=t=='insiders' and c=='transactionvalue'
            mult=f['multiplier_to_base']
            declared=spec['places']
            conditional=None
            if declared is not None and not conflict:
                conditional=str(Fraction(mult or 1,2*10**declared))
            if spec['kind']=='number':
                check(entry['fixed_point_read']+n['blank']==n['positions'],'encoding')
                notes.append('保留原文本。二进制浮点不得当作精确金额。实际单位、舍入方法及适用期间待核。')
            cards.append(dict(table=t,field=c,title=spec['title'],unit=spec['unit'],kind=spec['kind'],ddl=spec['sql'],
                key=spec['pk'],declared_multiplier=mult,declared_places=declared,conditional_half_step_in_base=conditional,
                unit_conflict_candidate=conflict,auto_convert=False,comparison_tolerance=None,
                source_text=f['official'],lineage=links,unresolved=notes,profile=entry,eligible=False))
            counts.update(fields=1,positions=n['positions'],numeric=int(spec['kind']=='number'),declarations=int(declared is not None),
                          checks_with_receipts=int(bool(links)),unit_conflicts=int(conflict),tolerances_released=0)
    check(len(cards)==len(dictionary) and all(counts[k]==r['precision']['counts'][k] for k in ('fields','positions','numeric')),'totals')
    check(counts['declarations']==r['metadata']['decimal_places_explicit'],'display rules')
    file=OUT/'字段精度约束.json'
    digest=save_new(file,cards)
    ref=OUT/'单位验收.json'
    receipt=dict(plan=sha(PLAN),version=RULE,snapshot=V,states={'B05':'PARTIAL'},binding=cfg,fields=digest,counts=dict(counts),
         scan=r['precision']['counts'],fx=r['fx']['states'],unit_issue=r['insider']['totals'],eligible=False,
         limits=['业务舍入、币种、披露版本及原始金额独立证据不足。数值表达通过不代表质量 A。',
                 '同一上游的不同计算方式只能复核计算。条件半格不用于自动修正、放行或估值。'])
    h=save_new(ref,receipt)
    if register:commit({'B05':('PARTIAL',ref)})
    print(ref,h,dict(counts))

if __name__=='__main__':
    with external_output_lock(M/'字段单位.lock'):run('--register' in sys.argv)
