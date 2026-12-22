"""Build publication cards from frozen v3; never rewrite v3 or execute indicators."""
from pathlib import Path
import hashlib,json,re,textwrap
from collections import Counter

BASE=Path(__file__).resolve().parent
SHA='092329eef3c36a7d7894cede70d8c685e0673516'
PIN='https://github.com/TA-Lib/ta-lib/blob/'+SHA+'/'

def clean(s):return re.sub(r'/\*.*?\*/|//[^\n]*','',s,flags=re.S)
def closing(s,start,left='(',right=')'):
    level=0
    for i in range(start,len(s)):
        if s[i]==left:level+=1
        if s[i]==right:
            level-=1
            if level==0:return i
    raise ValueError('Unclosed '+s[start:start+80])
def skip(s,i):
    while i<len(s) and s[i].isspace():i+=1
    return i
def statement_end(s,i):
    i=skip(s,i)
    if s[i]=='{':return closing(s,i,'{','}')+1
    if re.match(r'if\b',s[i:]):
        cond=s.index('(',i);end=statement_end(s,closing(s,cond)+1);nxt=skip(s,end)
        if re.match(r'else\b',s[nxt:]):return statement_end(s,nxt+4)
        return end
    return s.index(';',i)+1
def arguments(s):
    result=[];start=0;level=0
    for i,c in enumerate(s):
        if c in '([':level+=1
        if c in ')]':level-=1
        if c==',' and level==0:result.append(s[start:i].strip());start=i+1
    result.append(s[start:].strip());return result
def index(a):
    m=re.match(r'in(?:Open|High|Low|Close)\[(.*)\]$',a,re.S)
    if not m:raise ValueError('Not price reference '+a)
    return re.sub(r'\s+','',m.group(1))

SETTINGS={
 'BodyLong':('B',10,1),'BodyVeryLong':('B',10,3),'BodyShort':('B',10,1),'BodyDoji':('R',10,.1),
 'ShadowLong':('B',0,1),'ShadowVeryLong':('B',0,2),'ShadowShort':('U+D',10,1),
 'ShadowVeryShort':('R',10,.1),'Near':('R',5,.2),'Far':('R',5,.6),'Equal':('R',5,.05)}
HELPER='''O[j],H[j],L[j],C[j]为第j根同一口径OHLC。B(j)=abs(C[j]-O[j])；s(j)=+1若C[j]>=O[j]（含十字），否则-1；U(j)=H[j]-max(C[j],O[j])；D(j)=min(C[j],O[j])-L[j]；R(j)=H[j]-L[j]。
BodyGapUp(a,b)表示min(O[a],C[a])>max(O[b],C[b])；BodyGapDown(a,b)表示max(O[a],C[a])<min(O[b],C[b])。CandleGapUp(a,b)表示L[a]>H[b]；CandleGapDown(a,b)表示H[a]<L[b]。不等号均严格。
每项设置T包含范围range_T、期数p_T、系数f_T。对照基准b、受比较蜡烛j：A_T(b,j)=f_T*[sum_{k=b-p_T}^{b-1} range_T(k)/p_T] / d_T（p_T>0）；p_T=0时把方括号换成range_T(j)。d_T=2仅当range为U+D，否则1。阈值的平均窗排除基准bar b；不能默认b总等于j，以下每个调用均明确列出b与j。
&&为且，||为或，!为非，条件?:取所选分支；按伪代码顺序判断，保留else优先级。result就是当前i的输出整数码，不是概率或收益。optIn参数取卡片明确默认或传入值。'''

def pattern_rule(r):
    code=clean(r['formula_or_executable_rule']['definition_c'])
    # Candlestick functions have one output do-loop. Warm-up scans are while-loops.
    m=re.search(r'\bdo\s*\{',code);assert m,r['name'];left=code.index('{',m.start());end=closing(code,left,'{','}')
    body=code[left+1:end]
    first=re.search(r'\bif\s*\(',body);assert first,r['name'];stop=statement_end(body,first.start())
    core=body[first.start():stop]
    original_core=core
    assert 'outInteger[' in core,r['name']
    bindings=[]
    repeated_index_comparisons=[]
    def base_for(total):
        mm=re.search(re.escape(total)+r'\s*\+=\s*(.*?);',body,re.S)
        variable=None;value=None
        if not mm:
            a=re.match(r'(\w+)\[(\d+)\]$',total)
            if a:
                mm=re.search(re.escape(a[1])+r'\[(\w+)\]\s*\+=\s*(.*?);',body,re.S)
                if mm:variable=mm[1];value=a[2];rhs=mm[2]
            if not mm:raise ValueError('No update '+r['name']+' '+total)
        else:rhs=mm[1]
        if 'ta_candlerange' not in rhs:
            alias=re.match(r'\s*(\w+)',rhs)[1]
            definition=re.search(r'\b'+alias+r'\s*=\s*(ta_candlerange\([^;]+);',code,re.S)
            if not definition:raise ValueError('No range alias '+r['name']+' '+alias)
            rhs=definition[1]
        z=re.search(r'inOpen\[([^\]]+)\]',rhs);assert z,(r['name'],total,rhs)
        b=z[1]
        if variable:b=re.sub(r'\b'+variable+r'\b',value,b)
        return re.sub(r'\s+','',b)
    def convert(s):
        # Find outer calls, recursively simplify their arguments.
        out='';cursor=0
        for_loop=0
        while True:
            mm=re.search(r'\b(ta_\w+)\s*\(',s[cursor:])
            if not mm:out+=s[cursor:];break
            a=cursor+mm.start();par=s.index('(',a);z=closing(s,par);fn=mm[1];args=arguments(s[par+1:z])
            out+=s[cursor:a]
            if fn=='ta_candleaverage':
                setting=args[0].removesuffix('_rangeType');b=base_for(args[3]);j=index(args[4]);new=f'A_{setting}({b},{j})'
                entry={'symbol':new,'setting':setting,'baseline_bar':b,'compared_candle':j,'original_total':args[3]}
                if entry not in bindings:bindings.append(entry)
            elif fn in ['ta_realbody','ta_candlecolor','ta_uppershadow','ta_lowershadow','ta_highlowrange']:
                sym={'ta_realbody':'B','ta_candlecolor':'s','ta_uppershadow':'U','ta_lowershadow':'D','ta_highlowrange':'R'}[fn]
                indices=[index(a) for a in args]
                assert len(set(indices))==1,(r['name'],fn,'mismatched price index',indices)
                repeated_index_comparisons.extend(re.findall(r'<=|>=|==|!=|<|>',indices[0])*(len(indices)-1))
                new=sym+'('+convert(index(args[0]))+')'
            elif fn in ['ta_realbodygapup','ta_realbodygapdown']:
                sym='BodyGapUp' if fn.endswith('up') else 'BodyGapDown';new=f'{sym}({index(args[0])},{index(args[2])})'
            elif fn in ['ta_candlegapup','ta_candlegapdown']:
                sym='CandleGapUp' if fn.endswith('up') else 'CandleGapDown';new=f'{sym}({index(args[0])},{index(args[1])})'
            else:raise ValueError('Unknown helper '+fn)
            out+=new;cursor=z+1
        for a,b in [('inOpen','O'),('inHigh','H'),('inLow','L'),('inClose','C')]:out=out.replace(a+'[',b+'[')
        out=re.sub(r'outInteger\[outIdx(?:\+\+)?\]','result',out)
        out=out.replace('outIdx++;','').replace('fabs(','abs(')
        return out
    core=convert(core)
    core='\n'.join(s.rstrip() for s in textwrap.dedent(core).splitlines() if s.strip())
    state='无跨bar确认状态；每根用当时及以前OHLC和所列滚动阈值重算。'
    if r['name']=='CDLHIKKAKE':
        state='初始cd=0,patternResult=0,savedHigh=savedLow=0。正式start=max(requestedStart,Lookback)；先从i=start-3至start-1按同一识别/确认状态机重放但不输出，以恢复尚未过期的形态。每bar识别新形态优先于旧形态确认；判断完若cd>0则cd--。新形态cd=4，本bar递减后余3根可确认，确认时输出±200并清cd；非确认非新形态为0。'
    if r['name']=='CDLHIKKAKEMOD':
        state='初始patternCount=0,patternResult=0,patternHigh=patternLow=0。正式start=max(requestedStart,Lookback)；先重放i=start-3..start-1而不输出，并按每个i更新以i-2为基准的Near阈值。每bar识别新形态优先；判断后若patternCount>0则减1。新形态置4，本bar后余3根确认，确认输出±200并清count。'
    if r['name']=='CDLTRISTAR':state+='本条先把result=0，再逐项检查顶部/底部三星；保留后续条件对result的覆盖顺序。即使被比较实体是B(i-1)或B(i)，三个BodyDoji阈值调用的b和j都仍为i-2；自定义零期设置时也保留此规则。'
    threshold='\n'.join(f"- {x['symbol']}：基准b={x['baseline_bar']}，比较j={x['compared_candle']}，设置{x['setting']}（原和变量{x['original_total']}）。" for x in bindings) or '本条不依赖自适应蜡烛阈值。'
    used=sorted({x['setting'] for x in bindings})
    comparison_pattern=r'<=|>=|==|!=|<|>'
    comparisons_original=re.findall(comparison_pattern,original_core)
    comparisons_short=re.findall(comparison_pattern,core)
    assignments_original=len(re.findall(r'outInteger\[[^]]+\]\s*=',original_core))
    assignments_short=len(re.findall(r'\bresult\s*=',core))
    assert Counter(comparisons_original)-Counter(repeated_index_comparisons)==Counter(comparisons_short),(r['name'],'comparison change')
    assert re.findall(r'\bif\b|\belse\b|&&|\|\|',original_core)==re.findall(r'\bif\b|\belse\b|&&|\|\|',core),(r['name'],'branch topology change')
    assert assignments_original==assignments_short,(r['name'],'output assignment change')
    return {'format':'精确顺序布尔伪代码（仅识别/输出分支，非整函数）','rule':'共同记号见CANDLE_HELPERS_v4.md。\n'+threshold+'\n\n```text\n'+core+'\n```\n\n状态与初始化：'+state,'threshold_bindings':bindings,'settings_used':{s:SETTINGS[s] for s in used},'state_initialization':state,'static_conversion_audit':{'branch_and_boolean_operator_sequence_preserved':True,'comparison_counts_preserved_after_identical_index_deduplication':True,'identical_index_comparisons_deduplicated':repeated_index_comparisons,'output_assignment_count_preserved':assignments_original,'comparison_operators':comparisons_original,'numeric_execution':False},'mechanical_extraction':'源定义主输出循环的完整首个if/else树，保持条件和输出赋值；滚动累积更新等价改为明确A_T(b,j)。基本helper先核各价格数组索引完全相同再简写；长度反冲的重复索引比较去重不改选择。未执行数值测试。'}

if __name__=='__main__':
    data=json.loads((BASE/'talib_catalog_all_v3.json').read_text());out={}
    for r in data['records']:
        if r['name'].startswith('CDL') and not r['formula_or_executable_rule']['formula_markdown']:out[r['name']]=pattern_rule(r)
    (BASE/'pattern_rules_v4.json').write_text(json.dumps(out,ensure_ascii=False,indent=2)+'\n')
    (BASE/'CANDLE_HELPERS_v4.md').write_text('# 蜡烛规则共用精确定义\n\n'+HELPER+'\n\n默认设置（range,p,f）：\n\n'+ '\n'.join(f'- {k}: {v}' for k,v in SETTINGS.items())+'\n\n来源：'+PIN+'ta_codegen/input/helpers/candlestick.c 和 '+PIN+'src/ta_common/ta_global.c 。原始定义与条件分支分开固定，改变设置必须重新求Lookback。\n')
    print(json.dumps({'rules':len(out),'max_core_chars':max(len(x['rule']) for x in out.values())},ensure_ascii=False))
