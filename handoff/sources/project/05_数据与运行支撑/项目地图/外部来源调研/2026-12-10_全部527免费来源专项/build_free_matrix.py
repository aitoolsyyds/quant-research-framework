"""只从已保存公开证据生成调查表，不计算因子、不改生产数据。"""
import csv,json,pathlib,collections,hashlib
P=pathlib.Path(__file__).resolve().parent
OLD=P.parent/'2026-12-10_冻结527免费与付费全量核查'
OS=P.parent/'2026-12-10_OSAP63冻结对齐验证'
rows=list(csv.DictReader((OLD/'冻结527_逐项现成值与远程计算核查.csv').open(encoding='utf-8-sig')))
osap={r['定义ID']:r for r in csv.DictReader((OS/'OSAP63_冻结逐项对齐与应用判断.csv').open(encoding='utf-8-sig'))}
public=json.loads((OLD/'OSAP_公开文件实读证据.json').read_text())
oscols=set().union(*(set(v['columns']) for v in public.values()))-{'permno','yyyymm'}
gkxcols=set((P/'GKX94_头部与公开样本.txt').read_text().splitlines()[0].split(','))
demos={r['definition']:r for r in json.loads((P/'Twelve免费目录78项_公开demo检测.json').read_text())}
av=set('SMA EMA WMA DEMA TEMA TRIMA KAMA MAMA T3 MACDEXT STOCH STOCHF RSI STOCHRSI WILLR ADX ADXR APO PPO MOM BOP CCI CMO ROC ROCR AROON AROONOSC MFI TRIX ULTOSC DX MINUS_DI PLUS_DI MINUS_DM PLUS_DM BBANDS MIDPOINT MIDPRICE SAR TRANGE ATR NATR AD ADOSC OBV HT_TRENDLINE HT_SINE HT_TRENDMODE HT_DCPERIOD HT_DCPHASE HT_PHASOR'.split())
# 下列为明确的概念候选，不是公式一致断言。时间窗口、滞后、会计字段、版本仍须逐对验。
jkp_os=dict(ami_126d='Illiquidity',cash_at='Cash',gp_at='GP',saleq_su='RevenueSurprise',aliq_at='AssetLiquidityBook',at_gr1='AssetGrowth',at_turnover='AssetTurnover',bidaskhl_21d='BidAskSpread',coa_gr1a='DelCOA',dbnetis_at='NetDebtFinance',dgp_dsale='GrGMToGrSales',dsale_dinv='GrSaleToGrInv',dsale_drec='GrSaleToGrReceivables',dsale_dsga='GrSaleToGrOverhead',eqnetis_at='NetEquityFinance',gp_atl1='GPlag',inv_gr1='InvGrowth',inv_gr1a='ChInv',lti_gr1a='DelLTI',ncoa_gr1a='ChNCOA',netis_at='XFIN',op_atl1='OperProfLag',opex_at='OPLeverage',prc_highprc_252d='High52',rd5_at='RDcap',rd_sale='rd_sale',ret_12_1='Mom12m',ret_12_7='IntMom',ret_6_1='Mom6m',ret_36_12='LRreversal',rmax1_21d='MaxRet',sale_gr1='sgr',saleq_gr1='sgr_q',sti_gr1a='DelSTI',tax_gr1a='ChTax',ca_cl='currat',caliq_cl='quick',tax_pi='ETR')
for key,col in [('1_1an','MomSeasonShort'),('1_1na','Mom12mOffSeason'),('2_5an','MomSeason'),('2_5na','MomOffSeason'),('6_10an','MomSeason06YrPlus'),('6_10na','MomOffSeason06YrPlus'),('11_15an','MomSeason11YrPlus'),('11_15na','MomOffSeason11YrPlus'),('16_20an','MomSeason16YrPlus'),('16_20na','MomOffSeason16YrPlus')]:jkp_os['seas_'+key]=col
assert set(jkp_os.values())<=oscols
# GKX字段实读；解释参考第三方定义表，原作者代码页另存。不能当作冻结等价证据。
os_gkx=dict(AssetGrowth='agr',ChInv='chinv',ChTax='chtx',Mom12m='mom12m',Mom6m='mom6m',LRreversal='mom36m',FirmAge='age',MaxRet='maxret',BidAskSpread='baspread',Illiquidity='ill',GP='gma',Cash='cash',GrSaleToGrInv='pchsale_pchinvt',GrSaleToGrReceivables='pchsale_pchrect',GrSaleToGrOverhead='pchsale_pchxsga',GrGMToGrSales='pchgm_pchsale',AssetTurnover='chatoia')
# chatoia为行业调整的变化，不能对应水平AssetTurnover，删除而非凑匹配。
os_gkx.pop('AssetTurnover')
for name in 'currat depr pchcurrat pchdepr pchgm_pchsale pchquick pchsaleinv quick rd_sale salecash saleinv salerec sgr'.split():os_gkx[name]=name
assert set(os_gkx.values())<=gkxcols
jkp_gkx={k:os_gkx[v] for k,v in jkp_os.items() if v in os_gkx}
jkp_gkx.update(lt_gr1='lgr',ret_1_0='mom1m',rd_at='rd')
# GKX rd是研发增加虚拟变量，不是RD/AT，移除。
jkp_gkx.pop('rd_at')
fmp=dict(ca_cl='currentRatio',caliq_cl='quickRatio',cash_cl='cashRatio',at_turnover='assetTurnover',gp_sale='grossProfitMargin',ebit_sale='ebitMargin',ebitda_sale='ebitdaMargin',pi_sale='pretaxProfitMargin',inv_turnover='inventoryTurnover',ap_turnover='payablesTurnover',rec_turnover='receivablesTurnover',sale_nwc='workingCapitalTurnoverRatio',ocf_cl='operatingCashFlowRatio',ocf_sale='operatingCashFlowSalesRatio',ebit_int='interestCoverageRatio',tax_pi='effectiveTaxRate',ap_days='daysOfPayablesOutstanding',rec_days='daysOfSalesOutstanding',inv_days='daysOfInventoryOutstanding',cash_conversion='cashConversionCycle',rd_sale='researchAndDevelopementToRevenue')
# BQ只列可与冻结周期明确比较的项目；其余固定周期不冒充可任意设参。
bq=dict(AO='ao',CMF='cmf',DONCHIAN='donchian',HMA='hma_20',MACD='macd',ADX='adx',PLUS_DI='adx',MINUS_DI='adx',AROON='aroon',AROONOSC='aroon',SAR='psar',SUPERTREND='supertrend',ICHIMOKU='ichimoku',RSI='rsi',WILLR='willr',ROC='roc',MOM='mom',CMO='cmo',PPO='ppo',ULTOSC='ultosc',BOP='bop',ATR='atr',NATR='natr',BBANDS='bbands',PERCENTB='bbands',BBW='bbands',KC='keltner',OBV='obv',AD='ad',ADOSC='adosc',MFI='mfi',RVOL='rvol')
assert len(av)==51
cand=[];out=[]
def add(ident,source,col,level,url,check,gap,license):
 cand.append(dict(定义ID=ident,免费来源=source,列或端点=col,匹配层级=level,证据URL=url,实际检测=check,未完成项=gap,许可或权限边界=license))
for r in rows:
 ident=r['定义ID'];name=ident.split(':')[-1];family=r['来源家族'];start=len(cand)
 if family=='OSAP' and ident in osap:
  o=osap[ident];add(ident,'OSAP',name,'同一公开定义ID，已有局部冻结对照','https://huggingface.co/datasets/OpenSourceAP/CrossSection',o['数值验证']+'；192个月均有有限值；'+o['采用分组'],o['公式或口径差异']+'；全市场身份与历史可用时点未验','CC BY 4.0；保留版本与署名')
 if family.startswith('JKP') and name in jkp_os:
  add(ident,'OSAP跨库概念候选',jkp_os[name],'主题或公式结构相近，尚未逐对数值验证','https://github.com/OpenSourceAP/CrossSection/tree/9f053398c4995651d822e90d81526d0644c6f3e5/Signals/pyCode','现成Parquet真实schema有列；尚未逐列展开全部跨库样本','窗口/lag/分母/年度季度字段/252交易日与12月/季节月份键须逐对核；不可按名称覆盖','CC BY 4.0；不能把JKP/WRDS付费权限当免费')
 gcol=os_gkx.get(name) if family=='OSAP' else jkp_gkx.get(name) if family.startswith('JKP') else None
 if gcol:
  add(ident,'GKX94',gcol,'概念候选，公式和日期键未验','https://dachxiu.chicagobooth.edu/','作者公开ZIP HTTP206读取262144字节，94特征列和3条1957年真实股票行；未全量下载','不是当前持续更新源；末日未实读；agr符号、mom窗口、时点、缺失处理及身份未验','官网仅限研究，禁止投资/商业用途；不能直接用于正式模拟投资流程')
 if family=='TALIB':
  if 'Twelve Data' in r['候选来源']:
   d=demos.get(ident);check=d['result'] if d else '目录匹配，demo尚未完成'
   if d:check+='；已映射参数'+json.dumps(d['mapped_frozen_params'],ensure_ascii=False)+'；未映射'+json.dumps(d['unmapped_frozen_params'],ensure_ascii=False)
   add(ident,'Twelve Data',r['来源列或端点'].split(' | ')[0],'目录/服务器计算候选','https://api.twelvedata.com/technical_indicators',check,'公开demo不是用户Free账号权限；未做本地同日同输入等价；历史/退市/量价复权/全部分量未验','Basic免费8 credits/min、800/day；非商业范围和显示权限需按条款使用')
  if name in av:
   add(ident,'Alpha Vantage',name,'目录/服务器计算候选','https://www.alphavantage.co/documentation/#'+name.lower(),'技术目录有端点；仅IBM周RSI10公开demo实读，不能算本冻结项验收','需免费key；25次/日；完整参数/历史范围及冻结对照未验','免费限额与用途按官网；MACD和VWAP的Premium端点未列免费候选')
  if name in bq:
   add(ident,'Business Quant',bq[name],'目录与主要周期相合，API未调用','https://businessquant.com/docs/api/technical-indicators-list','完整52项官方目录实读；本定义主要参数可在固定配置找到；未进行API和数值对照','需要免费key；技术文档full history与通用定价1年历史冲突待实测；数据版本/输出分量未验','Free 300调用/日，0.1GB/月；内部研究与署名要求，外部显示另核')
 if family.startswith('JKP') and name in fmp:
  add(ident,'FMP免费评估受限',fmp[name],'财务概念字段候选，非冻结等价','https://site.financialmodelingprep.com/developer/docs/stable/metrics-ratios' if 'days' not in fmp[name].lower() and name!='rd_sale' and name!='cash_conversion' else 'https://site.financialmodelingprep.com/developer/docs/stable/key-metrics','官方财务接口文档字段/样例；未用免费账号实调','Basic限指定样本股票和少量年度记录；不是全市场2010—2025；分母平均资产/当期资产、时间滞后须核','250调用/日；持久数据库及重新显示权限受限，不能当生产免费替代')
 matches=cand[start:]
 if ident in osap:status='A_OSAP真实公开值已读_局部对照已做'
 elif matches:status='B_找到免费或研究限定候选_尚不等价'
 else:status='C_本轮未找到符合冻结定义的免费现成值'
 out.append({'定义ID':ident,'中文说明':r['中文说明'],'家族':family,'输出分量数':r['输出分量数'],'冻结参数':r['冻结参数'],'免费调查结论':status,'候选来源':' | '.join(dict.fromkeys(x['免费来源'] for x in matches)),'列或端点':' | '.join(x['免费来源']+':'+x['列或端点'] for x in matches),'本轮数值证据':' | '.join(x['实际检测'] for x in matches) if matches else '无符合本冻结定义的公开数值证据；并非断言全球不存在','仍需验证':' | '.join(dict.fromkeys(x['未完成项'] for x in matches)) if matches else ('QLIB42/Formulaic39需同一归一化、截面及表达式；开源程序不是预计算值' if family in ('QLIB','FORMULAIC101') else '保留原冻结程序；付费目录最后供确认'),'正式整列可替代':'尚无整列通过；不覆盖生产','付费线索_未试用':r['候选来源'] if not matches else '见付费待确认清单'})
assert len(out)==len({r['定义ID'] for r in out})==527
assert sum(int(r['输出分量数']) for r in out)==578
for name,data in [('冻结527_免费来源逐项匹配与检测.csv',out),('免费候选_逐对证据.csv',cand)]:
 with (P/name).open('w',encoding='utf-8-sig',newline='') as f:
  w=csv.DictWriter(f,fieldnames=list(data[0]));w.writeheader();w.writerows(data)
s={'definitions':527,'components':578,'categories':dict(collections.Counter(r['免费调查结论'] for r in out)),'by_source_candidate_definition_count':dict(collections.Counter(r['免费来源'] for r in cand)),'technical_free_name_union':len({r['定义ID'] for r in cand if r['定义ID'].startswith('TALIB')}),'twelve_demo_requests_completed':len(demos),'twelve_demo_results':dict(collections.Counter(d['result'] for d in demos.values())),'twelve_complete_parameter_mapping_count':sum(not d['unmapped_frozen_params'] for d in demos.values()),'full_column_frozen_replacements_accepted':0,'interpretation':'候选不等价，来源重叠不可相加；527清单调查完整不等于全市场数值验收完整','matrix_sha256':hashlib.sha256((P/'冻结527_免费来源逐项匹配与检测.csv').read_bytes()).hexdigest()}
(P/'免费核查统计.json').write_text(json.dumps(s,ensure_ascii=False,indent=2));print(json.dumps(s,ensure_ascii=False,indent=2))

# 完整52目录亦保留失败匹配，不把固定20日均线映射为冻结30日均线。
bq_rows=[]
for item in json.loads((P/'BusinessQuant_52目录表.json').read_text()):
 hits=[k for k,v in bq.items() if v==item[0]]
 bq_rows.append({'BusinessQuant端点':item[0],'公开固定参数':item[2],'冻结候选':','.join('TALIB::'+h for h in hits),'判断':'主要参数候选；完整输出与公式未验' if hits else '无本轮确认参数匹配；例如固定20日不能替代30日、CCI20不能替代CCI14','原文说明':item[3]})
with (P/'BusinessQuant_52项与冻结参数检查.csv').open('w',encoding='utf-8-sig',newline='') as f:
 w=csv.DictWriter(f,fieldnames=list(bq_rows[0]));w.writeheader();w.writerows(bq_rows)
