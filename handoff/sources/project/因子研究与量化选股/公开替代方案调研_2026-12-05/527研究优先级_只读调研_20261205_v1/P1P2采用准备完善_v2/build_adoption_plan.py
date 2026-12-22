"""Incremental semantic/adoption preparation. Parses definitions, never runs them."""
import collections,csv,hashlib,json,re
from pathlib import Path
from datetime import datetime,timezone

H=Path(__file__).resolve().parent;B=H.parent
ROOT=Path('/Users/LOCAL_USER/Documents/项目/量化研究')
catalog_path=ROOT/'因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_REAL统一计算入口_v46/catalog.json'
catalog=json.loads(catalog_path.read_text())['records']
old=json.loads((B/'P1P2只读准备Goal_20261205_v1/P1_P2完整准备证据.json').read_text())
original={r['定义ID']:r for r in json.loads((B/'527项完整证据.json').read_text())}
p1=json.loads((H/'p1_adoption_notes.json').read_text())
assert json.loads((H/'P1_CHECKPOINT.json').read_text())['count']==12
footer=json.loads((H/'OPENAP_FOOTER_COVERAGE.json').read_text())
openap={r['Acronym']:r for r in csv.DictReader((B/'evidence/openap_signals.csv').open())}
tex=(B/'evidence/jkp_documentation.tex').read_text().splitlines()
ta=json.loads((B/'指标手册资料/TALIB_216官方说明.json').read_text())
fields=list(csv.DictReader((ROOT/'因子研究与量化选股/研究数据/Sharadar全量资源交付复核_2026-12-01/字段与类型.csv').open(encoding='utf-8-sig')))
assert any(r['table']=='tickers'and r['field']=='cusips'for r in fields)

TECH={
 'TALIB::RSI':('14期Wilder上涨与下跌平滑比率','先选择趋势延续或短期反转假设，两种方向不能看完收益后再挑','递归初值、平价窗口与库版本；官方新版本中性50不代表旧项目版本也相同'),
 'TALIB::ROC':('10期价格变化率，百分数尺度','用于过去涨跌速度候选；与小数收益因子先统一单位','10期是本地冻结参数；ROC百分数与ROCP小数不同，不可重复乘100'),
 'TALIB::NATR':('14期真实振幅平滑后除以收盘价并乘100','先作为风险或仓位约束候选，不能默认数值高就是好股票','前收盘、跳空、Wilder递归种子、价格单位与缺值'),
 'TALIB::STDDEV':('5期价格标准差，倍数为1','先描述价格离散程度；跨股比较需另定标准化版本','是价格标准差而非收益波动率；不能无授权改成收益标准差'),
 'TALIB::ADX':('14期方向移动强度指标','先用来区分趋势强弱；方向需结合其他规则，不默认ADX高就会上涨','递归初值、DI计算、真实振幅及零分母'),
 'TALIB::OBV':('按收盘涨跌给成交量加减后累计','原始累计值不能直接跨股排名；如需窗口变化或归一化，应另立版本','累计起点、成交量单位、拆股调整和缺日'),
 'QLIB::BETA':('5期价格回归斜率除以当前价格','作为短期趋势斜率候选；不能当市场风险贝塔','Slope(close,5)/close，需保留Qlib算子及缺值约定'),
 'QLIB::STD':('5期价格标准差除以当前价格','描述相对价格波动，不等于日收益标准差','Std(close,5)/close，与TALIB绝对价格标准差的单位不同'),
 'QLIB::CORR':('5期收盘价与log(volume+1)的相关性','先作为价量关系特征，方向与持有期预先固定','不是价格与原始成交量相关；不能去掉log或+1'),
 'QLIB::WVMA':('5期绝对收益乘成交量的标准差，除以其均值加1e-12','描述量价变化的相对离散程度，先明确用途','不是成交量加权均价；保留Abs、波动/均值结构和1e-12')}

P2_NOTES={
 'VolumeTrend':('60个月成交量趋势回归斜率除以均量，至少30期','原作者代码还执行全样本1%/99%截尾删除；本地项目版本明确为raw、无全局trim。两者处理链不相同；全样本阈值还需历史时点审查。','作者版必须作为独立版本，不能覆盖本地raw值。'),
 'FirmAge':('按CRSP证券记录累计观察月数','作者代码按permno累计行数；本地记录从供应商覆盖开始，并有左边界排除。不能解释成IPO年龄或公司成立年龄。','优先保留已完成的本地观察月龄版，明确用途。'),
 'BetaTailRisk':('由月度极端尾部风险因子解释个股收益，滚动120个月回归','作者代码以每月全样本日收益5%尾部生成因子；本地是质量条件下的原生价格指数项目版。输入范围和质量条件不保证相同，少于72有效对的状态须保留。','优先保留已完成项目版；改用作者版需单独接受定义。'),
 'FirmAgeMom':('先按年龄资格筛选，再形成动量排序','作者代码累计CRSP历史并对特定ret缺失零填；本地年龄起点、资格、完整参考池和收益规则未闭合，现有全期是状态结果。','优先评估作者公开值作为不同版本候选；不重复生产本地HELD/NULL。'),
 'MomRev':('按同月参考池把半年动量和长期反转各分五组，再组合极端组','作者代码使用同月完整样本qcut，只有两类极端组合有0/1值；本地参考池未确认，不能拿可算子池分位代替。','优先评估作者值；若坚持本地参考池定义，先解决池，不补算。'),
 'MomVol':('在成交量较高股票中使用动量十分位','作者代码结合半年平均量三分位与动量十分位；本地资格轴与原作者全参考池不保证相同，已有完整状态轴不是有限分数。','优先评估作者值；本地状态保留，不重复生成。'),
 'MeanRankRevGrowth':('对历史多年收入增长排名做加权平均','原作者逐月在其参考样本排序，再取12、24、36、48、60月滞后；本地参考池未确认，当前全期均HELD。','优先评估作者公开值；它代表作者参考池下的排名，不能冒称本地Nasdaq排名。'),
 'RDAbility':('用历史研发与后续销售关系估计研发能力','作者代码依赖财报历史、研发及回归条件；本地仅6713条有限值，整体适用性与参考池未确认。','优先评估作者公开值；本地有限值和缺失状态保留，不假定整期可用。'),
 'BidAskSpread':('用高低价估计Corwin-Schultz价差','本地版本明确不使用报价状态过滤。该值是模型估计价差，不是实际bid/ask报价。','本地版与作者版分别保留，先核过滤和单位。'),
 'Price':('月末名义价格水平','名义未复权价格不能与拆股调整或分红调整价格混用；此项不在公开逐股面板。','保留本地名义价格版，WRDS作为可选来源，不重复买价格数据。'),
 'STreversal':('短期历史收益','作者代码的具体零填和月标签需按固定来源；此项不在公开逐股面板。','保留本地已通过短期收益版，不因公开字段缺失而全项重算。')}

def row_tex(n):
    needle=n.replace('_',r'\_')
    for line_no,line in enumerate(tex,1):
        parts=re.split(r'(?<!\\)&',line)
        if len(parts)>2 and parts[1].strip().strip('$').strip()==needle:
            return {'line':line_no,'formula':parts[2].strip(),'title':parts[0].strip()}
    return {'line':None,'formula':'使用固定代码或定义正文，非表格单行','title':''}

def field_names(x):
    out=set()
    if isinstance(x,dict):
        for k,v in x.items():
            if k in ['fields','actual_fields','effective_fields']and isinstance(v,list):out.update(s for s in v if isinstance(s,str))
            elif isinstance(v,(dict,list)):out.update(field_names(v))
    elif isinstance(x,list):
        for v in x:out.update(field_names(v))
    return sorted(out)

def source_text(n,priority):
    return (H/('P1原作者定义'if priority=='P1'else'P2原作者定义')/(n+'.py.txt')).read_text()

cards=[]
for prior in old:
    sid=prior['定义ID'];n=sid.split(':')[-1];p=prior['优先级'];o=original[sid];c=catalog[sid];params=c['parameters'];role=c.get('field_role_contract',{})
    card={'优先级':p,'指标名字':prior['指标名字'],'定义ID':sid,'已有结果':prior['已有本地正式结果'],
      '已有结果边界':prior['已有数值的边界'],'作者方法或准确表达式':'','本地关键输入':'；'.join(field_names(role))or o['本地输入字段'],
      '本地冻结参数':json.dumps(params,ensure_ascii=False,separators=(',',':')),'本地项目版本':c['effective_project_version'],
      '本轮补实的证据':'','实际差异或必须保留的规则':'','历史及预热要求':o['所需预热'],
      '建议采用路线':'','进入检验前条件':'','当前可直接用于选股吗':'否，尚未核完整适用条件且有效性未检验',
      '是否重算旧结果':'不重算；旧通过结果和失败/缺失状态均保留',
      '现成值可获取条件':o['现成逐股值'],'核验粒度':'静态定义和元数据，不是数值等价检验',
      '原作者公式证据':o['公式或定义证据URL'],'本轮新增证据定位':'','公开面板非空行元数据':'不适用或未验证',
      '公开日期覆盖结论':'逐股逐期非空覆盖未验证，不按字段存在认定全覆盖'}
    if sid in p1:
        a=p1[sid];card.update({'作者方法或准确表达式':a['作者方法'],'本轮补实的证据':a['已补实证据'],
         '实际差异或必须保留的规则':a['本地对照']+'；'+a['关键差异'],'历史及预热要求':a['预热与时点'],
         '进入检验前条件':a['关闭缺口需要'],'本轮新增证据定位':'p1_adoption_notes.json#'+sid})
    elif sid in TECH:
        a=TECH[sid];card.update({'作者方法或准确表达式':a[0],
         '本轮补实的证据':'已逐项对照冻结参数；复用已取得的官方算法说明，无新联网请求',
         '实际差异或必须保留的规则':a[2],'进入检验前条件':a[1]+'；明确持有期与时点后才可设计检验',
         '历史及预热要求':'递归和累计类须保留原种子及此前历史；有限窗口按冻结参数；不统一重置起点',
         '本轮新增证据定位':'catalog.json#records.'+sid+'；TECH说明',
         '核验粒度':'定义、参数、用途审阅；不重新执行指标'})
        if sid.startswith('QLIB:'):card['作者方法或准确表达式']=params['formula']
    elif sid.startswith('OSAP:'):
        text=source_text(n,p);definition=openap[n]['Detailed Definition'];guard=[]
        for line in text.splitlines():
            if any(t in line for t in ['fillna(0)','cuts=[1, 99]','min_periods=','min_samples=','qcut(']):guard.append(line.strip())
        extra=P2_NOTES.get(n)
        card.update({'作者方法或准确表达式':extra[0]if extra else definition,
         '本轮补实的证据':'已静态核对固定作者脚本；'+('规则定位：'+'；'.join(guard[:4])if guard else'保留脚本输入与形成步骤，未执行脚本'),
         '实际差异或必须保留的规则':extra[1]if extra else'本地为Sharadar项目版；原料、收益/财报时点与作者CRSP/Compustat不保证相同。'+('原作者有特定缺失零填；不得推广到项目HELD/NULL。'if 'fillna(0)'in text else ''),
         '进入检验前条件':'历史身份桥、作者与项目版选择、所需证券月份非空覆盖、历史资格与信息可用时点',
         '本轮新增证据定位':'P2原作者定义/'+n+'.py.txt'})
        if n=='VolumeTrend':card['历史及预热要求']='60个月回归窗口，至少30期；均量窗口和trim信息时点分别核，不机械只取60行'
        if n=='BetaTailRisk':card['历史及预热要求']='作者滚动120个月回归，至少72观察；尾部因子也需完整参考样本；本地质量规则另列'
        if n=='MeanRankRevGrowth':card['历史及预热要求']='增长本身需前期财报，随后还需12—60个月的历史排名；五年测试必须更早预热'
    else:
        rt=row_tex(n);ss=role.get('source_spec',{})if isinstance(role,dict)else{};exact=ss.get('exact_formula',{});expr=exact.get('catalog_version_expression')
        card.update({'作者方法或准确表达式':expr or rt['formula'],
         '本轮补实的证据':'已对照原定义表的变量名和冻结输入绑定；星号基础项有原作者回退，不能仅凭同名财报字段认定等价',
         '实际差异或必须保留的规则':'本地字段为'+card['本地关键输入']+'；作者基础项、年季报选择、币种和可得时点仍须按版本区分',
         '进入检验前条件':'选定本地或作者版本；本地需相应有效字段与历史覆盖，作者版还需实际权限和身份桥；未解决缺失不得补0',
         '本轮新增证据定位':'evidence/jkp_documentation.tex:'+str(rt['line'])+'；catalog.json#records.'+sid})
        if params.get('minimum_count'):
            card['历史及预热要求']=f"冻结参数最少{params['minimum_count']}个月位置；起点前仍需收益输入，不压缩缺失月"
            card['实际差异或必须保留的规则']+='；'+params.get('formula','')
        if isinstance(role,dict)and role.get('strict_four_quarters'):
            card['历史及预热要求']='本地要求完整四季或更长统计历史；具体更长窗口按该项定义，月度重复不增加季度样本'
            card['实际差异或必须保留的规则']+='；本地strict_four_quarters=True，缺季不随意拼接'
        if ss.get('source_window'):card['历史及预热要求']=ss['source_window']
        if n=='rmax5_rvol_21d':
            card['作者方法或准确表达式']='rmax5_21d / rvol_252d'
            card['本轮补实的证据']='作者固定finish_daily_chars函数及官方表同时确认分母为252d波动，不是21d波动'
            card['历史及预热要求']='分子为1个完整月，分母依赖12个完整日历月；不能只准备一个月'
            card['实际差异或必须保留的规则']+='；分母rvol_252d不得改名为rvol_21d'
        if n=='prc_highprc_252d':
            card['本轮补实的证据']='作者prc_to_high按日期取末价/最大价，检查数量并将恒定价格窗口置空；本地冻结参数min_ret_exc=120、min_price=120'
        if n=='prc':card['实际差异或必须保留的规则']+='；使用closeunadj名义美元价格，不能换成close或closeadj'
        if n=='bidaskhl_21d':
            card['作者方法或准确表达式']='由日高低价估计Corwin-Schultz价差，再形成月度特征；精确隔夜处理、过滤和单位依固定来源'
            card['实际差异或必须保留的规则']+='；本地无报价状态过滤，是高低价估计，不是真实盘口价差'
    if sid.startswith('OSAP:')and n in footer['signals']:
        f=footer['signals'][n];card['公开面板非空行元数据']=str(f['non_null_rows_metadata'])+'；全文件元数据计数，可能含NaN，不代表本项目有效值数'
        card['本轮补实的证据']+='；已从实际文件尾统计确认该字段有非空记录元数据，未下载数据页'
        card['公开日期覆盖结论']='全文件月份键元数据边界192512—202711；不能据此认定未来真实数据或本字段末期非空。须按所需历史和实际可用时点筛选，逐股覆盖仍未验'
    if sid in TECH:
        card['建议采用路线']='技术工具保留，先固定使用规则'
    elif sid in ['OSAP:2026.10:FirmAge','OSAP:2026.10:BetaTailRisk']:
        card['建议采用路线']='优先保留已完成本地项目版'
    elif sid in ['OSAP:2026.10:FirmAgeMom','OSAP:2026.10:MeanRankRevGrowth','OSAP:2026.10:MomRev','OSAP:2026.10:MomVol','OSAP:2026.10:RDAbility']:
        card['建议采用路线']='作者公开版候选优先；本地状态版暂缓'
        card['进入检验前条件']+='；明确接受作者参考池及版本差异，不能以本地状态完成冒充可用因子'
    elif sid.startswith('OSAP:')and n in footer['signals']:
        card['建议采用路线']='作者公开版候选；保留本地对照'
    else:
        card['建议采用路线']='优先保留本地项目版；授权作者版备选'
        card['进入检验前条件']+='；本地路线不以新买WRDS为前提，但仍需本地数据许可和覆盖满足要求'
    cards.append(card)

cards.sort(key=lambda r:(r['优先级'],r['定义ID']))
assert len(cards)==93 and len(p1)==12
missing=[r['定义ID']for r in cards if not all(r[k]for k in ['作者方法或准确表达式','本轮补实的证据','实际差异或必须保留的规则','进入检验前条件'])]
assert not missing,missing
with (H/'P1_P2逐项采用建议_v2.csv').open('w',encoding='utf-8-sig',newline='')as f:
    w=csv.DictWriter(f,fieldnames=list(cards[0]));w.writeheader();w.writerows(cards)
(H/'P1_P2采用卡片_v2.json').write_text(json.dumps(cards,ensure_ascii=False,indent=2))
counts=dict(collections.Counter(r['建议采用路线']for r in cards))
newfacts=[
 '30个公开字段有非空行元数据证据；不是仅确认字段名，不表示逐股有效值覆盖。',
 'Sharadar主表已有cusips候选字段；公开OpenAP面板只有PERMNO等键，尚缺带有效期的桥。不能按当前ticker或无日期CUSIP机械拼接。',
 'P1已逐项核作者核心公式和本地输入；Mom12m的特定零填、High52含当前月和ReturnSkew的行数门槛均已明确。',
 'JKP的126d/252d等由完整日历月分组实现；rmax5_rvol_21d的分母实际为252d波动，已核原代码。',
 'VolumeTrend作者有全样本1%/99%trim，本地是raw无global trim；不能称同一处理版本。',
 'OpenAP文件月份键元数据最大202711，不可据此宣称有2027真实行情或可用信号；具体原因和末期非空覆盖未验证。',
 '本地op_at有效绑定为ebitda+rnd，保留已纠正版本；不是opinc。']
summary={'P1':12,'P2':81,'total':93,'recommendation_counts':counts,'new_findings':newfacts,
 'source_code_files_new':{'OpenAP_P1':6,'OpenAP_P2':26,'JKP_aux_module':1},
 'metadata_footer_new_bytes':footer['received_bytes'],'historical_panel_value_pages_downloaded':False,
 'source_functions_executed':False,'project_efficacy_started':False}
(H/'SUMMARY_v2.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))

def table(rs,columns):
    def clean(x):return str(x).replace('|','\\|').replace('\n',' ')
    return '\n'.join('| '+' | '.join(clean(r[c])for c in columns)+' |'for r in rs)
p1rows=[r for r in cards if r['优先级']=='P1']
counttable='\n'.join('| '+k+' | '+str(v)+' |'for k,v in counts.items())
p1table=table(p1rows,['指标名字','作者方法或准确表达式','建议采用路线'])
report=f'''# P1与P2采用准备：完善版

2026年12月5日。P1的12项先完成定义对照，再补P2的81项。93项均有逐项采用建议。计算、有效性检验、账号登录和历史面板下载继续暂停。

## 结论有什么变化？

上一版回答“有什么、缺什么”。这一版补成“建议走哪条路线、具体不能混用什么、满足哪些条件才能进入研究”。建议不是已经批准切换数据源。

| 建议路线 | 项数 |
| --- | ---: |
{counttable}

对授权库候选，不再一律等待WRDS：已有本地项目版优先保留，作者授权版作为另一条备选路线。对已有全期HELD/NULL的本地项目，不重复生产同样的状态，优先评估作者公开版是否值得采用。

## P1的12项

| 指标 | 核实后的核心方法 | 建议 |
| --- | --- | --- |
{p1table}

每项具体差异、预热和关闭缺口的条件见[93项采用表](P1_P2逐项采用建议_v2.csv)。P1逐项详细说明见[p1采用说明](p1_adoption_notes.json)。

## 这轮真正补到的新证据

'''+ '\n'.join('- '+x for x in newfacts)+'''

## 怎样才可以导入公开逐股值？

先完成一个共享的历史身份对照方案，而不是给每个因子各拼一遍股票代码。

1. 以项目稳定证券ID为目标键，以PERMNO或JKP相应证券键为来源键。
2. Sharadar的cusips、figi、ticker只用于产生候选；核CRSP历史名称表的有效期，区分类股、换代码和代码回收。
3. 每条对应关系记录起止日期、来源版本、匹配依据和冲突。无法唯一对应就保留未知，不强行匹配。
4. 把现成值左连接到原项目历史Nasdaq资格表，报告未匹配和缺月；不拿供应商子池替换原参考池。
5. 区分作者无符号值、论文方向签名值和本地项目分数。未来收益、事后可交易性不能混入信号。

只制定了以上方案，没有生成实际身份桥。WRDS官方名称表说明支持历史有效期对应：[WRDS官方示例](https://github.com/wharton/wrds/blob/main/README.md)、[历史标识说明](https://wrds-www.wharton.upenn.edu/pages/wrds-research/database-linking-matrix/using-compustat-historical-identifier-notebook/)。

## 权限与许可怎么处理？

- JKP实际逐股入口已定位到官方指南中的contrib.global_factor，识别字段包括id、eom、gvkey、permno。下载时必须自行明确所需证券与字段，不盲目照抄主证券等筛选，更不能带入指南示例中的未来收益列。
- 现有学校邮箱不等于已有WRDS或CRSP/Compustat权限。本轮未登录、注册或查询私有账号，权限仍待实际验证。公开检索不能替代账号证据。
- OpenAP公开数据按CC BY 4.0注明来源。JKP公开组合许可不能替代其WRDS逐股及基础数据许可。本地已有Sharadar快照也不等于永久或商业使用许可已核实。
- 无新增数据访问时，继续保留已通过的本地版本和缺口；不购买、不切账号，不把权限未知扩成必须重算所有旧结果。

## 下一次执行可以从哪里开始？

1. 先决定P1采用本地项目版，还是把作者版作为独立版本。推荐保留旧本地结果，公开作者版先做身份与覆盖核对。
2. 对6项P1公开字段，共用同一身份桥方案和覆盖核对，不逐因子重复搭建。实际样本读取或历史面板取得尚未启动。
3. 对6项P1 JKP，按本地已有版本准备所需缺口；若要作者原料，再核真实账号与许可。
4. 在版本、身份、时间和检验规则明确且获准启动后，才补算或导入并检验。更长历史可按需要使用。

P2也已逐项列清公式或准确表达式、输入、窗口及采用条件，可在P1路线明确后按同一公共步骤接入。没有把P1与P2改成新的优先级。

## 保留的限制

没有取得逐证券逐月份非空覆盖或数值等价证据，不能宣称93项已可直接选股。没有进行有效性检验，不能宣称这些指标有用。文件尾非空统计可能包含NaN，日期键范围不是可交易数据范围。已有本地结果沿用原验收边界，不重新验收。

## 证据与恢复

固定作者脚本只作静态阅读，未导入、运行或安装新环境。OpenAP的固定代码版本与项目登记来源版本一致。JKP基础模块也按项目固定提交读取。P1的6个脚本先于P2的26个脚本取得；前一轮官方字典、组合发布清单和本地结果盘点直接复用。

本次只因旧schema证据未保存非空统计，增量读取一次Predictors文件尾，约1.07MB，不读历史数据页。保存结果后重用，不再次请求。

恢复时先读SUMMARY_v2.json、OPERATIONS_v2.json及CHECKPOINT_v2.json。只在新增信息、来源变化或新授权时推进相应缺口，不重跑原任务。
'''
(H/'P1_P2采用准备说明_v2.md').write_text(report)
operations=[
 {'operation':'reuse:v1-93-and-P1-inventory','result':'reused, no production output scan'},
 {'operation':'P1:12-semantic-cards','result':'source formulas, input/version differences, warmup and closing conditions recorded'},
 {'operation':'P2:81-semantic-cards','result':'exact formulas/parameters, fields and route recommendations recorded'},
 {'operation':'OpenAP:fixed-tree-and32-source-scripts','result':'static source reading only, 6 P1 then 26 P2; no execution'},
 {'operation':'JKP:fixed-aux-module','result':'static AST extraction; no module imports or market data'},
 {'operation':'OpenAP:footer-new-null-counts','bytes':footer['received_bytes'],'result':'new evidence beyond prior schema; zero value pages'},
 {'operation':'Sharadar:identifier-field-catalog','result':'cusips/figi candidate fields identified, no identity rows read'},
 {'operation':'WRDS:public-historical-ID-docs','result':'dated identifier route documented; no login, no entitlement claim'},
 {'operation':'Monash:bounded-public-search','result':'did not establish user or institution entitlement; no assumption or login; do not repeat without new input'}]
(H/'OPERATIONS_v2.json').write_text(json.dumps(operations,ensure_ascii=False,indent=2))
checkpoint={'status':'INCREMENTAL_ADOPTION_PREPARATION_COMPLETE_WITH_REQUIRED_DECISIONS',
 'counts':{'P1':12,'P2':81},'new_findings':newfacts,'recommendation_counts':counts,
 'not_started':['account login','identity bridge construction','panel value download','factor computation','efficacy'],
 'unresolved':['which data version user chooses','dated source-to-project identity bridge','per-security coverage','WRDS entitlement and purpose license','numeric equivalence','strict point-in-time history','efficacy'],
 'resume':'Read this record first; request only missing evidence under the actual authorized scope. Do not repeat static checks or old inventory.',
 'built_at':datetime.now(timezone.utc).isoformat()}
(H/'CHECKPOINT_v2.json').write_text(json.dumps(checkpoint,ensure_ascii=False,indent=2))
print(json.dumps(summary,ensure_ascii=False,indent=2))
