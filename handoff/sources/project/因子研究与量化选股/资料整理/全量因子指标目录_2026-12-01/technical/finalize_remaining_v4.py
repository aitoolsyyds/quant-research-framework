"""Create 206 publication cards, preserving every previously frozen byte."""
from pathlib import Path
from collections import Counter
import hashlib,json,re
from build_remaining_v4 import pattern_rule
from research_refinements_v4 import REFINE

BASE=Path(__file__).resolve().parent
def dump(p,d):p.write_text(json.dumps(d,ensure_ascii=False,indent=2)+'\n')

HT={
 'HT_DCPERIOD':('按自适应Hilbert核估计相邻复相量的转角，夹限周期后再平滑，输出主导周期的bar数。','按HILBERT_SHARED_v4.md启动该函数自身的Hilbert核与周期P、SP；本条输出SP。基础Lookback=32，默认unstable=0最低33条；若设置Auto/额外unstable，仍按本条精确Lookback重求。'),
 'HT_DCPHASE':('用自适应周期长度对平滑价格做单频正弦/余弦投影，再按源码的象限和相位补偿分支输出角度。','按共同算法独立求SP与50槽smoothPrice，N=floor(SP+0.5)，Real/Imag分别为最近N条的sin/cos投影；按共同文档的atan比值、零Imag分支、+90、+360/SP、Imag<0加180、>315减360顺序得到phase。输出phase（度）。基础Lookback63，默认最低64条。'),
 'HT_SINE':('将本函数估计的主导周期相位变为正弦线及领先45度的正弦线，描述周期位置而非未来价格。','独立运行共同相位算法；outSine=sin(phase*pi/180)，outLeadSine=sin((phase+45)*pi/180)。不要将领先线的名称理解为未来输入。基础Lookback63，默认最低64条；平价相位退化单列。'),
 'HT_TRENDMODE':('把相位进度、正弦交叉、趋势持续长度及价格偏离趋势线组合成0/1周期或趋势状态；不是多空方向。','先独立运行共同Hilbert/相位/趋势均线步骤。trend先1；Sine和Lead交叉则days=0且trend=0；days递增后若days<0.5SP令0；若0.67*360/SP<phase变化<1.5*360/SP再令0；最后若TL!=0且abs((smoothPrice-TL)/TL)>=0.015强制1。输出最终trend，保留覆盖优先级。基础Lookback63，默认最低64条。'),
 'HT_TRENDLINE':('按估计的主导周期取原始输入均值，再以4/3/2/1权重平滑均值，得到自适应瞬时趋势线。','独立求共同周期SP，N=floor(SP+0.5)。M_t为最近min(N,50)条原始X之和除N（N=0取0）；TL=(4M_t+3M_{t-1}+2M_{t-2}+M_{t-3})/10，移位保存M。输出TL，不用smoothPrice均值替代X。基础Lookback63，默认最低64条。')}

MATH={
 'ADD':'对齐的两序列逐元素相加；只有可相加的量纲才有解释。','SUB':'对齐的两序列逐元素相减，保留输入顺序和符号。','MULT':'对齐的两序列逐元素相乘，输出单位为两输入单位的乘积。','DIV':'逐元素计算第一输入除第二输入；零分母按本版本浮点规则产生NaN/Inf，不能补0。','CUMSUM':'从明确锚点开始累积输入，保留开始位置依赖；不是固定窗口滚动和。','SUM':'对每条输出求最近n条的滚动和，窗口移出旧值，不累计全部历史。','MAX':'求最近n条输入的最大值。','MIN':'求最近n条输入的最小值。','MINMAX':'同时输出同窗最小值和最大值，属于两个已有算子的打包接口。','MAXINDEX':'求滚动最高值对应的输入绝对bar索引，并保留源码并列值规则。','MININDEX':'求滚动最低值对应的输入绝对bar索引，并保留源码并列值规则。','MINMAXINDEX':'打包输出同窗最小与最大值的绝对bar索引，不是距今bar数。',
 'ACOS':'对无量纲x取反余弦，x应在[-1,1]，输出弧度。','ASIN':'对无量纲x取反正弦，x应在[-1,1]，输出弧度。','ATAN':'取反正切，输出弧度；不等于带双坐标的atan2。','CEIL':'向正无穷方向取整，负数也遵此规则。','FLOOR':'向负无穷方向取整，负数也遵此规则。','COS':'输入以弧度表示，逐项取余弦。','SIN':'输入以弧度表示，逐项取正弦。','TAN':'输入以弧度表示，逐项取正切，奇点附近需另检查数值。','COSH':'逐项取双曲余弦，输入过大可能溢出。','SINH':'逐项取双曲正弦，保留输入符号并检查溢出。','TANH':'逐项取双曲正切，将有限实数压缩到(-1,1)。','EXP':'逐项取自然指数e^x，需明确无量纲输入及溢出域。','LN':'对严格正的归一值取自然对数，不自动把价格转成收益。','LOG10':'对严格正的归一值取以10为底的对数。','SQRT':'对非负输入取平方根，输出单位为输入单位平方根。'}

def compact_lookback(r):
    return {'minimum_bars_rule':r['lookback']['minimum_input_rule'],'function_definition':r['lookback']['exact_definition'],'parameters_explicit':r['parameters'],'global_configuration':{'unstable_per_id':0,'auto_stabilization':'OFF','candle_settings':'11 defaults in CANDLE_HELPERS_v4.md'},'settings_dependency':'GLOBAL_SETTINGS_v4.md','default_minimum_bars':r['lookback']['default_minimum_bars_static_simple_expression_only'],'default_numeric_status':r['lookback']['numeric_default_status'],'definition_url':r['formula_or_executable_rule']['source_url']}

def main():
    old=json.loads((BASE/'talib_catalog_all_v3.json').read_text())
    published=json.loads((BASE/'publication_40_v3.json').read_text());old_ids={x['id'] for x in published['records']}
    frozen=json.loads((BASE/'DELIVERY_MANIFEST_v3.json').read_text());old_errors=[]
    # The v3 manifest also included builder scripts; this v4 adds new scripts only.
    for f in frozen['files']:
        p=BASE/f['path']
        if not p.exists() or hashlib.sha256(p.read_bytes()).hexdigest()!=f['sha256']:old_errors.append(f['path'])
    assert not old_errors,old_errors
    rows=[];pattern_audit=[]
    for r in old['records']:
        if r['id'] in old_ids:continue
        n=r['name'];formula=r['formula_or_executable_rule']['formula_markdown'];extra=None;helper_refs=[]
        if n.startswith('CDL') and not formula:
            extra=pattern_rule(r);formula=extra['rule'];helper_refs=['CANDLE_HELPERS_v4.md']
            # Comparison operators in the exact output branch survive abbreviation unchanged.
            original=r['formula_or_executable_rule']['definition_c'];pattern_audit.append({'id':r['id'],'bindings':extra['threshold_bindings'],'source_sha256':r['formula_or_executable_rule']['source_sha256'],'format':'output decision tree with mathematical helper abbreviations','state_handling':extra['state_initialization']})
        if n in HT:principle,formula=HT[n];helper_refs=['HILBERT_SHARED_v4.md','GLOBAL_SETTINGS_v4.md']
        elif n in MATH:principle=MATH[n]
        else:principle=r['principle_zh']
        assert formula,(n,'missing compact rule')
        research=dict(r['research_protocol_zh'])
        if n in REFINE:research=dict(zip(['question_zh','target_zh','baseline_or_event_zh','falsification_zh'],REFINE[n]))
        if n.startswith('CDL'):
            helper_refs=['CANDLE_HELPERS_v4.md','GLOBAL_SETTINGS_v4.md']
            # Make the event's mathematical definition part of its specific protocol.
            research['event_definition_zh']=f"严格按本条{r['name_zh']}顺序布尔条件触发；各非零输出码分别计数，逐个条件的阈值上下邻值/等值和前置背景单独核对。"
            research['null_or_counterfactual_zh']='按本条不同实体/影线/跳空谓词逐个消融，匹配前趋势、实体、区间与流动性；不是将所有形态并成一次泛化IC。'
            if extra:research['specific_thresholds_and_state']=extra['threshold_bindings'] or extra['state_initialization']
        elif r['auxiliary_only']:
            research={'question_zh':f'{r["name_zh"]}是否在其数学定义域与对齐规则下精确实现本条运算？','target_zh':principle,'baseline_or_event_zh':f'独立逐元素/逐窗口按本条公式实现{n}，加入常数、符号、边界和极端幅值；索引函数核绝对bar及ties。','falsification_zh':'若定义域、量纲、索引或数学恒等式不符则拒绝计算；本项为辅助，不因单独计算正确而声称预测有效。'}
        # Add each definition's own formula and outputs as the concrete object of the research question.
        research['mechanism_under_test_zh']=r['tests']['numerical_specialized']
        research['specific_outputs']=r['outputs']
        source=r['source'];doc=(Path(source['official_doc_snapshot'])).read_text();introduced=re.search(r'Added in ([^\n]+)',doc)
        unreleased=n in ['ALLIGATOR','CE','GATOR','MACDV','MAENV','SHARPE','SKEW','SORTINO','SSF']
        versions={'snapshot':'2026-12-01','code_commit':old['source_commit'],'introduced_as_stated_in_current_doc':introduced.group(1).rstrip('.') if introduced else None,'website_tracks_main':True,'not_a_release_equivalence_claim':True,'unreleased_in_pinned_changelog_0_8_4':unreleased,'release_warning':'固定CHANGELOG将本函数列在0.8.4 Not Released Yet；这是main定义，不声称已发版或现有安装可调用。' if unreleased else '以固定提交为准；未核现有安装提供此函数。','raw_official_notes':r['official_notes_and_failure_caveats'],'review':'网站参数/公式可能不同于旧安装；当前源码和快照为准，不把Added in版本当本次数值也适用于旧版。'}
        identity={'id':r['id'],'kind':'auxiliary_operator' if r['auxiliary_only'] else ('discrete_event_detector' if n.startswith('CDL') else r['role']),'count_as_independent_alpha':False,'family':r['deduplication']['family_id']}
        if n in ['MINMAX','MINMAXINDEX']:identity['bundle_of']=['MIN','MAX'] if n=='MINMAX' else ['MININDEX','MAXINDEX']
        if n=='MA':identity['kind']='MA type dispatcher, not additional independent alpha'
        if n=='WILLR':identity['conditional_equivalence']='与同窗、同价、非退化的未平滑FastK相差-100；先按窗口/输出对齐和零区间分支核，不能机械跨默认周期合并。'
        rows.append({'id':r['id'],'name':n,'name_zh':r['name_zh'],'aliases':r['aliases'],'category':r['category'],'identity':identity,'principle_zh':principle,'formula_or_rule':formula,'helper_refs':helper_refs,'thresholds_and_state':extra,'inputs':r['inputs'],'outputs':r['outputs'],'output_values':r['output_values'],'units':r['output_units'],'parameters':r['parameters'],'lookback':compact_lookback(r),'warmup_and_initialization':r['initialization_and_warmup'],'missing_and_cleaning':r['missing_and_cleaning'],'timing':r['information_timing'],'failure_modes_zh':r['failure_modes'],'official_notes':r['official_notes_and_failure_caveats'],'research_protocol_zh':research,'numerical_test':r['tests']['numerical_specialized'],'tolerance':r['tests']['numerical_tolerance'],'acceptance_layers':r['tests']['acceptance_layers'],'source':source,'version_conflicts':versions,'status':'PUBLICATION_CANDIDATE_SOURCE_RULES_REVIEWED_NO_NUMERICAL_OR_MARKET_RUN'})
    assert len(rows)==206 and len({r['id'] for r in rows})==206
    common={p.name:p.read_text() for p in [BASE/'CANDLE_HELPERS_v4.md',BASE/'HILBERT_SHARED_v4.md',BASE/'GLOBAL_SETTINGS_v4.md']}
    payload={'version':'technical-publication-remaining-v4','source_commit':old['source_commit'],'excludes_published_first40':True,'record_count':len(rows),'common_definitions':common,'records':rows}
    dump(BASE/'publication_remaining_v4.json',payload)
    for i in range(0,len(rows),50):dump(BASE/f'publication_remaining_{i//50+1:02d}_v4.json',{**payload,'record_count':len(rows[i:i+50]),'records':rows[i:i+50]})
    dump(BASE/'pattern_conversion_audit_v4.json',{'rules':len(pattern_audit),'records':pattern_audit,'numeric_execution':False,'review_note':'缩写提取保留整棵输出if/else树；只精简helpers和移除输出缓冲游标。阈值基准由滚动更新/缓存初值定位，源与默认设置已固定。'})
    validation={'status':'PASS_DOCUMENT_SCHEMA_AND_SOURCE_BINDINGS_ONLY','remaining_records':len(rows),'total_functions_with_prior40':len(rows)+40,'unfilled_formula_count':sum(not r['formula_or_rule'] for r in rows),'new_compact_candle_rules':len(pattern_audit),'new_hilbert_rules':len(HT),'auxiliary_records':sum(r['identity']['kind']=='auxiliary_operator' for r in rows),'chinese_names':sum(bool(r['name_zh']) for r in rows),'research_protocols':sum(all(r['research_protocol_zh'].get(k) for k in ['question_zh','target_zh','baseline_or_event_zh','falsification_zh']) for r in rows),'category_counts':dict(Counter(r['category'] for r in rows)),'v3_frozen_files_unchanged':True,'numeric_default_lookback_not_solved':sum(r['lookback']['default_minimum_bars'] is None for r in rows),'exact_lookback_rules_present':all(r['lookback']['function_definition'] for r in rows),'numeric_tests_run':False,'market_experiments_run':False,'notion_written':False,'old_goals_resumed':False,'independent_semantic_acceptance':'PENDING_CONTROLLER'}
    dump(BASE/'validation_remaining_v4.json',validation)
    print(json.dumps(validation,ensure_ascii=False))

if __name__=='__main__':main()
