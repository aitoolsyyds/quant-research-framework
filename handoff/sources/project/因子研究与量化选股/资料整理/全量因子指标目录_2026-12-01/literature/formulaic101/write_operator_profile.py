"""Shared paper-math glossary;does not execute financial operators."""
from pathlib import Path
import json
ROOT=Path(__file__).resolve().parent
O={
'R':{'source':'rank(x)','math':'在同日既定证券截面中取x的相对次序','known':'截面排序，不是单股历史排序','unknown':['输出是否0..1/0..N/1..N、归一化分母未明确','并列秩、缺失与有效池选择未明确；不能把0.5阈值自动解释为中位数']},
'Lag':{'source':'delay(x,d)','math':'x在d日前的值','unknown':['交易日/日历日、缺失日期和分数d如何处理需明确；一般按有效交易会话拟实现不能当原纸已写']},
'Diff':{'source':'delta(x,d)','math':'x_t−x_{t−d}','unknown':['继承Lag的日期与缺失约定，不补ffill']},
'Corr':{'source':'correlation(x,y,d)','math':'过去d个日观测上的Pearson相关 corr(x,y)','unknown':['最少成对有效数、零方差、非整数d和缺失删除规则未逐一明确']},
'Cov':{'source':'covariance(x,y,d)','math':'过去d个日观测的中心化乘积均值或样本协方差，具体自由度待核','unknown':['ddof=0或1未披露、有效样本和缺失规则未披露']},
'L1':{'source':'scale(x,a=1)','math':'a*x_i/Σ_j|x_j|，按同日截面归一','unknown':['Σ|x|=0或含缺失时的结果未披露','它是数学缩放，不自动表示可成交权重或净敞口为0']},
'Pow_paper':{'source':'signedpower(x,a)','math':'原纸明写x^a，本资料保留普通幂文字定义','unknown':['名称signedpower与常见sgn(x)|x|^a实现有歧义，不替原作者改写','负底分数幂、0^0/负指数和溢出处理未披露']},
'Lin':{'source':'decay_linear(x,d)','math':'过去n日线性加权均值；最新到最旧权重n,n−1,...,1，总和n(n+1)/2','unknown':['原文给权重方向与归一，但非ts前缀分数d的逐函数取整及缺失重归一未单独披露']},
'N':{'source':'indneutralize(x,g)','math':'x_i−mean(x_j | g_j=g_i)，同日组内减均值','unknown':['组内权重按所写算术均值理解；缺失组、单股组、PIT分类和不同时分类体系未完全规定','不等行业回归残差+市值中和或对未来行业去均值']},
'T_min':{'source':'ts_min(x,d)；min(x,d)在第二项为数值日窗时','math':'min{x_t,...,x_t−n+1}','unknown':['缺失/未满窗口规则未规定']},
'T_max':{'source':'ts_max(x,d)；max(x,d)在第二项为数值日窗时','math':'max{x_t,...,x_t−n+1}','unknown':['缺失/未满窗口规则未规定']},
'T_argmax':{'source':'ts_argmax(x,d)','math':'过去n日最大值发生在哪一天的编码','unknown':['0/1起点、最旧/最新方向、并列最大值选择均未明确']},
'T_argmin':{'source':'ts_argmin(x,d)','math':'过去n日最小值发生在哪一天的编码','unknown':['同argmax未披露项，不套numpy/pandas默认']},
'T_rank':{'source':'ts_rank(x,d)','math':'当前x在过去n日样本的次序','unknown':['输出尺度、并列与缺失规则未披露；不能默认与R同一归一尺度']},
'S':{'source':'sum(x,d)','math':'Σ_{j=0}^{n−1}x_{t−j}','unknown':['最少有效数、缺失跳过与分数d的逐函数取整未单独披露；不是复利']},
'P':{'source':'product(x,d)','math':'Π_{j=0}^{n−1}x_{t−j}','unknown':['缺失、空乘积、溢出及分数d约定未单独披露']},
'SD':{'source':'stddev(x,d)','math':'过去n日x围绕其窗口均值的标准差','unknown':['样本/总体自由度与最少有效数未披露；不自动年化']},
'U_min/U_max':{'source':'某些min/max第二参数为序列表达式','math':'保留原调用关系，未自动解释为逐元素最小/大','known':'论文只明定min(x,d)=ts_min、max同理；#71等第二项是时间序列，按d日窗无法直接解释','unknown':['逐元素重载是可能解释，但未由原纸明确定义；须单独裁定版本后才能执行']},
'Cases':{'source':'condition ? a : b','math':'条件为真取a，否则取b；布尔比较保留所有等号与严格不等号','unknown':['缺失比较的三值逻辑未披露，不能默认缺失为False；布尔算术编码需冻结']},
'Abs/Ln/Sgn':{'source':'abs/log/sign','math':'绝对值、自然对数、符号函数的常规定义','unknown':['负/零对数与缺失、sign(0)的程序边界虽有数学习惯仍需实现合同；不通过epsilon擅改原式']},
'power':{'source':'^','math':'保留原实数幂关系和全部指数','unknown':['定义域、变量指数及数值范围需要逐节点核查']}}
p=dict(source='https://arxiv.org/pdf/1601.00991v3#page=15',source_pages=[15,16],operator_section_label='PDF实际重复标A.1 Functions and Operators，输入为A.2；前文称A.2/A.3，属原排版标号不一致',time_window_rule={'explicit':'ts_{O}(x,d)原文明确非整数d→floor(d)','known_ts':'T_min/T_max/T_rank/T_argmax/T_argmin及明确作为ts别名的数值min/max','not_silently_extended':'其他无ts前缀函数含分数d时保留候选floor解释，不能将未逐一写出的细节宣传成无歧义','window_inclusion':'本资料候选索引包含当前日到n−1日前；具体交易日历与完整/缺失窗口仍需冻'},input_rule={'O,C,H,L,W':'同一证券日期、币种与拆股单位的日价格；W为真实日VWAP，不能由OHLC精确重建','V':'成交股数','r':'日close-to-close收益；现金分配/退市复权定义原纸未完整披露','K':'历史market cap；类股/公司范围未逐项披露','A_d':'过去d日平均每日美元成交额，不是平均股成交量','g':'同日历史行业/子行业/大类，多处g不必同一分类体系'},operators=O,global_missing='本资料不选择未披露的ties、ddof、NA、未满窗口、0分母或取整补充规则；这些未知阻断相应数值复现，不能用第三方库运行成功替代作者定义',test_profiles={'T1':'数学转写：逐子节点/常数/括号、条件等号、恒等/反例；本轮只做元数据核查','T2':'数据时点：日全量价格/量/VWAP和历史分类、市值、复权/退出及可用时刻','T3':'算子语义：ties/缺失/域/退化窗口/取整/arg索引；仅后续授权时做数值样例','T4':'研究：单路径/安慰剂/同族简单基线、1/2/5/10日衰减与样本外、多重检验；期限为建议不是论文逐项披露','T5':'可交易性：成本、借券、日内报价时点、流动性/容量及组合内部交叉不能按原文汇总假定免费','T6':'保真限制：公式存在与论文当年汇总结果不代表当前股票池、当前每项有效性或生产可用'},copyright='原作者AppendixB p17明确WorldQuant保留AppendixA公式/代码权利；数学解释引用不是开源许可；发布时用自己的解释和必要数学定义，不粘贴整页或整段原代码')
(ROOT/'operators.json').write_text(json.dumps(p,ensure_ascii=False,indent=2)+'\n');print(len(O))
