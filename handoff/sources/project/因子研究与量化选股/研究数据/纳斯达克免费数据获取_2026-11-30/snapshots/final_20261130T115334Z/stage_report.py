"""Freeze a reviewable coverage snapshot while independent raw batches continue."""
from collections import Counter
import csv
import json
from pathlib import Path
from acquire import ROOT,now
from audit import prices


def read(name):return json.loads((ROOT/'derived'/name).read_text())


def manifest(name):
    p=ROOT/(name+'_manifest.jsonl')
    return [json.loads(x) for x in p.read_text().splitlines()] if p.exists() else []


def run():
    prices()
    stamp=now();price=read('price_quality.json');cf=read('companyfacts_quality.json')
    sub=read('submissions_quality.json');fg=read('companyfacts_availability_gate.json')
    fs=read('fsds_quality.json');cross=read('cross_mode_quality.json')
    form=[r for r in {r['accession']:r for r in manifest('form25')}.values() if r['status']=='downloaded']
    fsrows=manifest('fsds');fsok={r['path']:r for r in fsrows if r['status']=='downloaded'}
    text_counts=Counter()
    for row in form:
        text=row['fields'].get('descriptionClassSecurity') or ''
        if any(s in text.lower() for s in ['note','bond','debenture','warrant','preferred','unit','right']):
            text_counts['explicit_noncommon_text_or_package_review']+=1
        elif any(s in text.lower() for s in ['common stock','ordinary share','common share']):
            text_counts['common_or_ordinary_text_candidate_not_certified']+=1
        else:text_counts['unclassified_class_text']+=1
    coverage=[
        ['当前证券目录','实际获取','Nasdaq5608条/其他市场7701条/SEC10400映射行','current_only；不等于公司数或历史普通股资格'],
        ['历史上市地/类型/类股稳定键','部分实际获取','Form25及7家公司完成事件原件','完整有效区间0；CIK是发行实体，ticker不是永久键'],
        ['逐股日线OHLCV','实际获取并隔离',f"{price['downloaded_ticker_requests']} ticker请求/{price['completed_series']} series",'按口径保留原件；异常与身份未核段不用于研究'],
        ['复权价格/推导比率','实际获取并隔离','raw/full/split三个快照','同日OHLC缩放核验；比率不是供应商事件表'],
        ['分红ex-date/现金额及拆股事件','部分实际获取','已有Apple4拆1公告；7家退出事件','Kibot guest不开放adjustments；广泛行动表缺失'],
        ['退市终值/现金流','部分实际获取','7家公司8份8-K原件','现金权利非到账；换股/CVR需追踪；一份CELG是资产出售'],
        ['财务原始结构化观察与版本','实际获取',f"{cf['fact_observations']:,}观察/{cf['members']} JSON成员",'全SEC范围，非Nasdaq筛选；空对象与schema缺字段单列'],
        ['财报accession/接收UTC','实际获取',f"{sub['total_filing_metadata_rows']:,}申报元数据行",'逐accession连接；缺接收锚点禁止asof'],
        ['历史SIC/申报公司名','实际获取并待时区连接',f"{len(fsok)}个已完成FSDS季度包",'SIC as-of filing；不推断连续行业区间；2009Q1为空表'],
        ['历史股数','部分实际获取','公司事实中的股数概念及单位','实体合并口径/多股类与披露时点仍需映射'],
        ['逐股历史市值','待获取或推导','股数与价格原始层已部分具备','不能同CIK所有类股共用一份股数；不以交易量替代股数'],
        ['行业SIC→FF49规则','复用实际获取','免费获取试验_2026-11-30/derived/ff49_ranges.csv','规则不是公司历史行业；需先连接申报SIC'],
        ['交易日历','实际派生并局部官方复核','1971—2026共14093会话；XNAS实际别名为XNYS','第三方工程参考；2026-11-27半日市官方交叉核；非个股停牌/资格'],
        ['上市/可靠性申报元数据','实际派生','57943个CIK×accession候选记录','注册/上市通知/不再依赖索引；正文未下载部分不得当原件或已核受影响期间'],
        ['市场/因子/无风险参考收益','实际获取','French七份daily/weekly/monthly原件','跨市场作者研究回报；非本Nasdaq同池基线，无历史发布锚点'],
        ['利率报价参考','实际获取','FRED DGS10/DTB3共19018日期行','年率报价非日收益；当前修订历史非PIT，保留缺失与单位'],
        ['分钟/逐笔/盘口','仅文档确认免费样例','Kibot少数IBM/WDC等样例','本任务优先日线；不能由日线重建；未下载广泛盘中数据'],
        ['需账户/付费的广泛参考层','仅文档确认','AlphaVantage历史listing等','未开户/未买/未用付费API；不计实取'],
    ]
    with (ROOT/'derived/field_coverage.csv').open('w') as f:
        w=csv.writer(f);w.writerow(['field_family','status','actual_scope','limitation']);w.writerows(coverage)
    mapping=dict(version=3,prices=dict(has_header=False,delimiter=',',encoding='utf-8-sig',
        source_columns=['date','open','high','low','close','volume'],date_format='%m/%d/%Y',
        read_csv_contract='supply header=None and the exact six names; never infer header from first bar',
        date='MM/DD/YYYY session label in America/New_York; not publication time',
        currency='vendor US equity convention USD, security exceptions require check',
        price_mode_semantics='raw is vendor unadjusted=1 request label, not proof every historical value is nominal contemporaneous trade price; AAPL early history requires unit/adjustment review',
        volume='vendor_raw requested volume, actual historical share/adjustment units unverified by date segment; adjusted-mode volume is not accepted actual traded shares',
        series_key=['source','vendor_ticker','adjustment_mode','snapshot_sha256'],security_id=None,
        qualification='not inferred from price presence, Q/G/S, nonETF or current company map',
        price_factor='ratio of matching-date adjusted close/raw close is snapshot-derived, not a verified event',
        invalid_rows='quarantine zero/negative OHLC, invalid ordering, nonfinite, negative/noninteger volume; preserve source'),
        companyfacts=dict(entity_key='CIK, not security',vintage_key=['cik','taxonomy','concept','unit','start','end','accn'],
        available_at='exact SEC acceptanceDateTime anchor by same CIK/accession; missing means WAIT. Strategy use time needs explicit release latency, session and execution assumptions; may not be earliest issuer disclosure.',
        unit='preserve supplied units; never merge currencies or shares/ADR classes implicitly',
        period='end is reporting period, not availability; apply companyfacts_availability_gate before historical-realised features',
        revisions='retain all accessions; value change candidates are not automatically restatements'),
        fsds=dict(key='adsh links sub and num; num also keys tag/version/ddate/qtrs/uom/segments/coreg',
        sic='as assigned at filing, not continuous security industry membership',
        accepted='naive EDGAR timestamp preserved; connect accession to supplied UTC before feature use',
        ddate='source may round to month end; original filing/companyfacts needed for exact fiscal date',
        coreg_segments='do not sum dimensioned/co-registrant and consolidated facts'),
        aggregation=dict(daily='keep session-date vendor-mode OHLCV',weekly_monthly='same security only; first open/max high/min low/last close/sum volume from one mode over complete sessions after volume unit approval',
        availability='aggregate available only after last included session and source release; fundamentals only after disclosure',
        prohibitions=['no duplicate sum across three price modes','no forward fill future fundamentals','no daily reconstruction of minute/tick data','no last bar as terminal entitlement']),
        terminal_events=dict(economic_right_valuation='research labels need an approved valuation/timing convention for verified entitlements, stock elections and CVRs',
                             ledger_cash_available='actual settlement cash timing is separate and cannot be assumed from nominal consideration',
                             rule='missing actual cash receipt does not automatically bar every research use; no nominal cash fill without approved event rule'))
    (ROOT/'derived/field_mapping.json').write_text(json.dumps(mapping,ensure_ascii=False,indent=2))
    plan_complete=price['completed_series']==12945 and not price['failures'] and len(form)==5948 and len(fsok)==71
    state='本计划请求已全部结束，无后台采集队列。' if plan_complete else '独立长批次尚在采集。'
    text=f'''# 免费数据覆盖与缺口

阶段快照：{stamp}。{state}以下只计算已关闭并记入manifest的文件，`.part`不计入。采集窗口内各文件独立留UTC和内容版本，不宣称提供商在同一瞬间冻结。

已取得广泛免费原始层；历史纳斯达克普通股完整资格有效区间仍为0。当前可开放原件读取、规范接口与限定工程核验。正式因子、IC、策略回测均未运行。支出A$0，没有开户或接受新账户协议。

日线计划是4,302个当前非ETF非测试宽候选加13个历史诊断代码，共4,315个ticker请求、12,945个ticker×调整口径。ticker不是已认证证券数。原生研究可采用证据核定的类股键与所需时间段，OSAP逐股对照才另需相应PERMNO桥。

## 实际文件与验收状态

| 原始层 | 已完成数量 | 覆盖与质量状态 |
|---|---:|---|
| Nasdaq当前目录与SEC当前映射 | 3个文件，合计1,414,986字节 | 5,608证券行、7,701其他市场证券行、10,400实体/ticker/exchange映射行；current_only |
| SEC submissions.zip | 1,578,485,771字节，{sub['members']:,}成员 | {sub['primary_entity_files']:,}主实体JSON、{sub['historical_shards']:,}分片；{sub['total_filing_metadata_rows']:,}申报元数据行；1980-01-02至2026-11-27；全成员CRC通过 |
| SEC companyfacts.zip | 1,429,559,739字节，{cf['members']:,}成员 | {cf['valid_cik_fact_objects']:,}个具CIK事实对象中{cf['fact_observations']:,}观察，非证券数；全成员CRC及JSON语法通过；{len(cf['empty_source_objects'])}空对象、{len(cf['business_schema_errors'])}非空缺cik对象隔离 |
| 财务常用16概念派生表 | {cf['selected_fact_rows']:,}观察行 | 保留accession及精确接收UTC；{fg['rows_excluded_from_generic_historical_realised_loader']:,}行隔离；余数只是时点门槛候选，未认证会计定义或证券桥 |
| SEC FSDS季度包 | {len(fsok)}/71个已完成ZIP，{sum(r['bytes'] for r in fsok.values()):,}字节 | 发布范围2009Q1至2026Q3。当前离线统计覆盖{len(fs['packages'])}包，{sum(x['submissions'] for x in fs['packages']):,}申报行、{fs['company_ciks']:,}公司CIK；2009Q1表头无数据 |
| Kibot日线三口径 | {price['completed_series']:,}成功series，{price['downloaded_ticker_requests']:,} ticker请求 | {price['rows_including_three_adjustment_modes']:,}行含三口径重复；raw有{price['distinct_ticker_session_pairs']:,} ticker-session行；整体最早{price['first_date']}、最晚{price['last_date']}，不是每股完整覆盖 |
| Nasdaq Form25原件 | {len(form):,}/5,948份当前已取申报原件 | 完成范围为5,945份XML及3份SGML嵌入XML。含债券、优先股、权证；件数非证券数，签署日非退出生效日 |
| 历史Nasdaq退出完成事件 | 7家公司、8份8-K | ATVI、SPLK、XLNX、CELG、ALXN、ABMD、CTXS。CELG的066707是OTEZLA资产出售，保留但不算股权退出 |

## 价格类条件开放与隔离

价格快照时点为{price['as_of_utc']}，有{price['ohlcv_invalid_rows']:,}行OHLCV异常、{price['duplicate_dates']}重复日期、{len(price['failures'])}次失败请求。原始文件全部保留。失败和异常不补零，不按未来标签完整性删候选。

ACET、ACT、AEP、ABEO、ABOS、ARBK、AAPL共21份串行复核全部与并发原件SHA一致。它证明异常可重复，不能证明历史证券身份或数据正确。ABOS有全零占位，ARBK有OHLC零而close非零，均隔离。ACET/ACT等跨口径日期集不同，不能取交集后宣布通过。

`raw`只表示向供应商请求了`unadjusted=1`，不是全部历史名义成交价或实际股数认证。AAPL1980首日该口径OHLC约0.513393，价格/量调整单位需分段原件核对。不能把该口径直接用于所有历史开盘成交或成交金额代理，也不因此否定所有后期字段。

`cross_mode_quality.json`在{cross['as_of_utc']}核了{len(cross['checks'])}个ticker候选。{cross['counts'].get('FORMAT_AND_SCALAR_CHECK_PASS_IDENTITY_AND_EVENTS_WAIT',0)}个通过格式、全日期集与同日OHLC缩放检查，{cross['counts'].get('QUARANTINE',0)}个隔离。通过类别可用于读取和聚合工程检查，历史资格、类股及公司行动仍WAIT。缩放容差只核自洽性，不是独立价格真值。不能把这些候选称为通过验收的历史普通股池。

证券级条件证据见`derived/security_conditional_batches.json`。事件原件能证明选定发行人、证券类别及事件关系，不能证明从价格最早日到退出日的完整历史资格。现金对价是权利，换股需后续股票，CVR需单独追踪，均不能拿最后成交价代替。研究标签中的经济权利估值与账本现金实际可用时间分别建模。缺实际到账证据不自动禁止所有研究用途，但本任务未批准任何名义对价填充或CVR估值规则。

`derived/date_field_quality.csv.gz`与`field_year_quality.csv`按日期、字段和年份分别列数值质量及原因。收盘价动量无需一概依赖high/low通过；close仍须独立价格、调整、类股与资格证据。`field_mapping.json`明确日线无表头、六列顺序及日期格式，读取时不能把首条bar当列名。

日期QA仅覆盖其summary记录的序列快照和每行source_sha，不自动覆盖之后下载的新文件。已验收QA及映射副本保留于`snapshots/`，后续报告引用各自时间和范围。

`derived/purpose_field_batches.json`逐用途列已核字段证据与剩余条件。`AAPL_close_action_conditional_batch.json`保留2020-07-30 SEC普通股/AAPL/Nasdaq登记观察，以及六个指定日期的两源close值。2020-08-27请求raw close500.04与独立split close125.01000213623047乘官方拆股比例4后，只差0.0000085449美元，单日尺度交叉核通过；不是全历史名义价、volume或正式研究池通过。其余日期仍保留收盘约定差异，不为了吻合删源值。

## daily、weekly、monthly可支持的因子族

| 频率 | 当前允许用途 | 开放研究所需条件 |
|---|---|---|
| daily | 干净价格片段的趋势、动量、反转、波动、高低价和成交量特征读取/聚合工程核验 | 同一类股历史桥、相应日期资格、原始价格及分红拆股口径、停牌/退出处理通过；目前完整池未通过 |
| weekly | 从同一日线series按交易周聚合OHLC及raw volume | 核日历和周末可用时点，不跨换代码/类股，不把3口径volume重复加总 |
| monthly | 月趋势/动量、波动/流动性及月末财务对齐工程 | 同上；未来收益还需下一允许成交时点与持有期完整现金流；财报按acceptance，不能按period_end |
| 财报型任意更新频率 | Assets、利润、现金流、股数等原始版本的读取和accession对齐 | 原始语义、单位/币种、时点隔离、CIK到证券桥通过；改变数值候选不等于已核重述 |
| 行业中性/规模/估值 | 已有申报SIC及部分股数基础层 | 历史SIC归属及生效点、类股股数和历史市值连接仍缺；French规则不是公司归属 |

## 财务与行业边界

财务派生表共有{cf['selected_fact_rows']:,}行，{cf['selected_missing_acceptance']:,}行缺精确acceptance。另有2,413条end晚于filed候选，其中376条股息相关、2,037条其他概念；252条极早期末需原件复核。原因可能重叠，隔离并集为{fg['rows_excluded_from_generic_historical_realised_loader']:,}行。未来有效股息可作为已公布信息另研究，不当历史已实现值。

raw期末范围1927至2215包含异常，绝不当作真实样本覆盖。380,680个同概念/单位/期间的跨版本值变化只叫候选，不声称已核实际重述。另有原件核过的KHC个案，见`derived/KHC_restatement_verified.json`：2017Assets由120,232百万美元改为120,092百万美元，年度归属于普通股股东的净利润由10,999百万改为10,941百万。该归属行不能与含非控股权益的合并总利润混同。2019-05-06 Item4.02已含未经审计修订估计，2019-06-07另有后续10-K，分别保留接收时间。暂缓使用受影响数值是本案例保守可靠性政策，不是此前从未公开修订信息的结论。不能把后续版本回填旧时期，也不能在不再依赖通知后无条件延用旧值。

SEC季度数据的accepted原样保留，必须按accession连接UTC后使用；filed、accepted与period是不同字段。精确SEC接收锚点不代表所有策略立即可用，仍需显式发布延迟、会话与交易约定，并可能晚于发行人最早披露。FSDS在2024年重新处理，保留当前下载版本，不声称是当年数据库快照。

`listing_reliability_filing_index.csv.gz`从20,629个财务文件种子对应的已取SEC申报索引提取57,943个CIK×accession元数据记录。包括27,698条注册或证书候选、23,289条上市/标准通知候选及7,070条不再依赖通知候选，类别可重叠。它帮助找原件，不能把Item3.01等同实际退市、把8-A等同普通股，或把Item4.02自动扩大为全部公司财务冻结。

现有免费路径的剩余边界也具体保留：WIKI官方小请求在前轮403且发布历史停于2018；Stooq前轮及本轮Web访问均遇浏览器验证，本轮正常浏览器未呈现有效页面，已关闭临时标签，不绕验证；FINSABER V1作者许可已声明但上游采集权利、完整行动及2025覆盖仍未核，不把未下载全包写成实取。原报告只读复用，无新账户或采购。

已按正确账号实际收回一次Gemini只读方法审阅，原文和主控采纳边界见`Gemini只读审阅与采纳.md`。采用按close/OHL/单位/现金可用分用途判断；未采用从SEC封面自动推连续上市区间的建议。worker未联网，其候选不算新增来源证据。

## 市场与利率参考层

`derived/reference_quality.json`核了French七份日、周、月因子原件及FRED的DGS10/DTB3。French是作者广泛美股因子，非本Nasdaq同池基线，当前历史可能修订，不能当当时预测输入。回报单位为百分比，转小数只除100一次。2025后作者改用CRSP CIZ，分红再投资约定与旧FIZ不同。

FRED CSV有19,018个日期行，1954-01-04至2026-11-25，DGS10缺2,808值、DTB3缺802值，原缺失保留。两者为年化百分比利率报价，DGS10为投资口径、DTB3为贴现口径，不是日投资收益。该文件是当前修订历史，无历史发布版本，不能不加限制作为PIT特征。

## 逐字段状态与来源许可

字段矩阵见`derived/field_coverage.csv`，规范映射见`derived/field_mapping.json`。manifest保存官方URL、UTC、可得的响应版本头、字节和SHA256。提供商版本号未给或未捕获时记unknown，以内容SHA识别本批版本。价格manifest还含行数、字段、日期及校验结果。ZIP表的字段和行数在`derived/fsds_quality.json`。

SEC公开数据及fair access见[官方API说明](https://www.sec.gov/search-filings/edgar-application-programming-interfaces)、[季度数据说明](https://www.sec.gov/data-research/sec-markets-data/financial-statement-data-sets)、[网站公开信息政策](https://www.sec.gov/about/privacy-information)。本地保留文档原件，SEC请求按受限并发与节流执行。

Kibot使用[官方匿名guest](https://www.kibot.com/api/api-access.html)和[公开限速](https://www.kibot.com/api/rate-limits-and-throttling.html)。[许可](https://www.kibot.com/license.html)允许本人内部使用和归档，禁止转售或分发原数据。没有使用用户私有凭据。Nasdaq目录公开可下载，但本批未认证额外再分发许可，记unknown，不对外分发。

已有6.7GB OSAP及此前案例、French规则只读复用，未重复下载。OSAP不是逐股OHLCV全数据。AlphaVantage等需要账户的来源只有文档证据；无key未调用。付费资格/全行动/永久证券桥和广泛终值目前没有免费完整解决方案。

## 可复现文件

`acquire.py`负责bootstrap、bulk、fsds、prices、terminal_events。`form25.py`按固定索引取得退出原件。`audit.py`读取ZIP成员而不全解压，核CRC、行数、原始版本和接收锚点。`refine_financials.py`保留异常候选并输出隔离表。`cross_mode.py`核口径。`stage_report.py`冻结本覆盖快照。成功文件按SHA恢复，失败记录保留；长批次结束后再统一重试可恢复网络失败并刷新验收表。

结论为分层验收：原始取得及已完成文件格式/CRC可验；历史全Nasdaq普通股资格、广泛行动/终值及全研究数据质量仍WAIT。不存在“免费全市场完整数据已通过”的结论。
'''
    (ROOT/'免费数据覆盖与缺口.md').write_text(text)
    snapshot=dict(as_of_utc=stamp,price=price,form25_completed=len(form),form25_text_hints=dict(text_counts),
                  fsds_completed=len(fsok),fsds_audited_packages=len(fs['packages']),
                  historical_eligibility_intervals=0,research_runs=0,cost_AUD=0)
    (ROOT/'derived/stage_snapshot.json').write_text(json.dumps(snapshot,ensure_ascii=False,indent=2))
    print('stage report written',stamp,flush=True)


if __name__=='__main__':run()
