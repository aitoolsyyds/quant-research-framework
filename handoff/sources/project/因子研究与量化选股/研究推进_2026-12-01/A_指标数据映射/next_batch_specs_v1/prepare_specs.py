"""Build bounded next-batch specifications; no panel, labels or efficacy work."""
from pathlib import Path
import hashlib
import csv
import gzip
import json
import math
import sys
from datetime import datetime, timedelta
import pyarrow.parquet as pq

OUT = Path(__file__).resolve().parent
A = OUT.parent
ROOT = A.parents[1]
CAT = ROOT / '资料整理/全量因子指标目录_2026-12-01'
CTRL = ROOT / '中控/新中控接手_2026-12-01'
receipts = {}


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def read(path):
    path = Path(path)
    raw = path.read_bytes()
    receipts[str(path)] = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
    return json.loads(raw)


def record_source(path, ranges=None):
    path = Path(path)
    raw = path.read_bytes()
    receipts[str(path)] = {'sha256': hashlib.sha256(raw).hexdigest(), 'bytes': len(raw)}
    return {'path': str(path), **receipts[str(path)], 'line_ranges': ranges or [[1, len(raw.splitlines())]]}


def save(name, obj):
    (OUT / name).write_text(json.dumps(obj, ensure_ascii=False, indent=2) + '\n')


def footer(path):
    q = pq.ParquetFile(path)
    i = q.schema_arrow.names.index('date')
    stats = [q.metadata.row_group(g).column(i).statistics for g in range(q.metadata.num_row_groups)]
    stats = [s for s in stats if s and s.has_min_max]
    return {'path': str(path), 'columns': q.schema_arrow.names, 'rows': q.metadata.num_rows,
            'date_min_footer': str(min(s.min for s in stats)), 'date_max_footer': str(max(s.max for s in stats)),
            'inspection': 'Parquet footer only; no data pages read or large-file hash',
            'coverage_claim': '文件总体范围，不代表单证券窗口完整或用途批次已放行'}


def main():
    frozen = {str(p): digest(p) for p in A.rglob('*') if p.is_file() and OUT not in p.parents}
    matrix = {r['source_id']: r for r in read(A / 'support_matrix.json')}
    osap = {r['source_id']: r for r in read(CAT / 'osap/osap_331_source_cards_v1.0.0.json')}
    jkp = {r['catalog_id']: r for r in read(CAT / 'literature/jkp153_root_reviewed_v3.json')}
    ta = {r['id']: r for r in read(CAT / 'technical/talib_catalog_all_v3.json')['records']}
    contract = read(CTRL / '首批正式执行合同_v1.json')
    read(CTRL / 'B_数据适配中控验收.json')
    read(ROOT / '研究推进_2026-12-01/B_数据适配/data_readiness.json')
    jkp_source = record_source(CAT / 'literature/sources/jkp/src/jkp/data/aux_functions.py', [[6941, 6963], [7029, 7120]])
    std_source = record_source(CAT / 'technical/sources/pinned/ta_codegen/input/stddev/stddev.c')
    var_source = record_source(CAT / 'technical/sources/pinned/ta_codegen/input/var/var.c')
    adapter = record_source(ROOT / '研究推进_2026-12-01/B_数据适配/adapter.py')
    legacy = record_source(ROOT / '研究框架/sharadar_adapter.py')
    boundary_path = ROOT / '研究数据/Sharadar研究适用性审查_2026-12-01/derived/prices_boundaries_native.parquet'
    daily_path = ROOT / '研究数据/Sharadar全历史_2026-12-01/clean/stocks.parquet'
    footers = {'month_boundaries': footer(boundary_path), 'daily_source': footer(daily_path)}
    scope = {
        'version': 'next-batch-specs-v1.0.0', 'status': 'PROPOSED_SPECIFICATIONS_NOT_CONTROLLER_FROZEN',
        'universe': 'historically Nasdaq-listed ordinary common equity; conditional supplier reconstruction; same-native class',
        'notation': {
            't': 'score period_id的日历月，以America/New_York会话定义；不是UTC月份取整',
            'E(m)': '真实XNAS会话表中日历月m最后交易会话日期；不以最后存在报价日代替',
            'P_m': '同快照stocks.closeadj在E(m)的正有限价格；只用于总收益区间，不能再加分红',
            'C_d': '同快照stocks.close：仅拆股调整的日收盘USD/标准化股，非stocks.high',
            'V_d': '同快照stocks.volume：拆股调整股数，非金额',
            'R_m': 'P_m/P_(m-1)-1，必须实际两个端点有效，不默补缺月或零收益',
            'r_d': 'closeadj_d/closeadj_prev_expected_session-1；缺前一实际会话价格不能用更早行代替',
            'A(d)': '现有B available_after：输入日期d之后第一个交易会话的收盘UTC；明确保守假设，不是实测发布延迟',
        },
        'global_rules': ['本规格是Sharadar自行重算新版本，不是CRSP/JKP原料数值复制',
                         '评分保留security_id、period_id、definition_version、latest_input_available_at、snapshot_id、质量原因',
                         '有效评分与未来标签分开；未来缺标签不删除评分，缺特征不填零',
                         '公司行动/终止/身份异常仅按相关证券输入窗口隔离，沿用用途权利规则，不全局阻断',
                         '无IC/分组/回测或全期数值运行；方向不从结果倒推'],
        'clock_profiles': {
            'LAGGED_T_MINUS_1_OR_EARLIER': {
                'score_at': 'close_utc(E(t))+1second；逐输入必须A(d)<=score_at',
                'input_cutoff': '每项具体公式决定，最晚E(t-1)，绝不纳入月t未来价格',
                'earliest_allowed_score': 'max(A(d) for all dependency rows)+epsilon；本候选采用固定月末评分日程而非立即发布',
                'entry': 'first session open_utc strictly after score_at；通常是月t+1首个交易日开盘',
                'first_pair_clock_reusable': True,
            },
            'CURRENT_MONTH_DELAYED': {
                'score_at': 'A(E(t))+1second，即月t+1第一个交易会话收盘后1秒',
                'input_cutoff': '月t末完整数据；先核全窗口输入可用再评分',
                'earliest_allowed_score': 'A(E(t))+epsilon；不可使用close(E(t))+1second的首对时钟',
                'entry': 'first session open_utc strictly after delayed score_at；通常月t+1第二个交易日开盘',
                'first_pair_clock_reusable': False,
                'needs_new_label_plan': True,
            },
        },
        'label_timing_draft': {
            'anchor': '具体clock_profile的expected_entry_at；标签开始严格晚于signal_available_at',
            '1m': '初拟退出为月t+2首个交易日开盘；延迟组仍从实际较晚entry算到此固定退出，实际持有会短约一个会话',
            '3m_6m': '退出分别为月t+4/月t+7首个交易日开盘；实际会话时刻在新标签计划中逐期固定',
            'separate_plan_required': '即使月末评分时钟相同，新增factor/version也必须注册独立trial与标签键；不得复用首对冻结factor_id表冒充新实验',
            'boundary_policy': '不因缺价/退出/退市/数据末尾提前退出；未来结果缺失保留原因。closeadj信号与open+现金经济财富标签分别处理，不重复调整',
            'labels_generated_here': False, 'controller_must_accept_before_research': True,
        },
        'time_blocks_draft': contract['time_blocks'],
        'history_exposure': '继承首批历史观察边界；2022-2025仅historical review，不宣称全新未见测试。新规格单独预登记。',
        'statistical_contract': '仅提出主诊断期限，不复用首对4项Holm家族或自动扩充显著性检验；主控在新trial冻结检验族及缺失/重叠处理',
    }
    specs = []

    def add(sid, project_version, formula, direction, unit, window, missing, profile, reuse, new_ops,
            readiness, relations, diagnostics, source_formula=None, extra=None):
        r = matrix[sid]
        assert r['data_support_status'] in {'可支持', '需适配'}
        if sid in osap:
            card = osap[sid]
            implementation = card['sources']['implementation']
            src = record_source(implementation['local_path'])
            assert src['sha256'] == implementation['sha256']
            version = {'commit': implementation['commit'], 'release': implementation['version']}
            src_formula = card['definition']['precise_implementation_formula']
            src_direction = card['definition']['direction']
        elif sid in jkp:
            card = jkp[sid]
            src, version = jkp_source, {'commit': card['source_version']}
            src_formula, src_direction = card['formula'], card['direction']
        else:
            card = ta[sid]
            src, version = std_source, {'commit': card['source']['implementation_commit']}
            src_formula = card['formula_or_executable_rule']['formula_markdown']
            src_direction = {'sign': None, 'meaning': '数值算子，不提供选股收益方向'}
        req = []
        for field in (['stocks.volume'] if sid.endswith(':VolSD') else ['stocks.close', 'stocks.volume'] if sid.endswith(':DolVol') else
                      ['stocks.close'] if sid.endswith(':High52') else ['stocks.closeadj']):
            req.append({'field': field, 'unit': 'snapshot_split_adjusted_shares/day' if field.endswith('volume') else 'USD/snapshot_split_adjusted_share',
                        'date_field': 'stocks.date', 'no_second_adjustment': True})
        spec = {'source_id': sid, 'fixed_source_version': version, 'source_evidence': src,
                'source_formula': source_formula or src_formula, 'source_direction': src_direction,
                'definition_version': project_version, 'project_exact_formula': formula,
                'formula_alias_policy': '仅完整项目表达式/窗口/缺失/数据/时钟相同才共享计算；原始来源不自动等同',
                'direction': direction, 'output_unit': unit, 'input_fields': req,
                'window_and_minimum_history': window, 'missing_zero_policy': missing,
                'clock_profile': profile, 'clock': scope['clock_profiles'][profile],
                'original_input_frequency': '日行情或其源月度聚合；具体来源算式见source_formula',
                'project_input_frequency': 'daily source -> exact calendar endpoints' if sid not in {'OSAP:2026.10:High52','OSAP:2026.10:MaxRet','OSAP:2026.10:DolVol','OSAP:2026.10:VolSD','TALIB::STDDEV'} else 'actual-session daily rows; no synthetic missing bars',
                'score_frequency': {'monthly': '主规格；按profile评分', 'weekly': '不纳入此版本；改评分日程需另冻端点/标签', 'daily': '不纳入此版本；改每日评分需另定合同'},
                'diagnostic_horizon_draft': diagnostics,
                'reuse_implementation': reuse, 'required_new_operators': new_ops,
                'data_readiness': readiness, 'related_versions': relations,
                'computation_state': 'SPECIFIED_NOT_PANEL_EXECUTED',
                'research_conclusion': '尚未产生', 'effect_or_labels_executed': False,
                'differences_from_source': [], 'details': extra or {}}
        specs.append(spec)
        return spec

    lag = 'LAGGED_T_MINUS_1_OR_EARLIER'
    delayed = 'CURRENT_MONTH_DELAYED'
    shared_missing = '所有所需日历月端点须正有限且唯一；缺月/缺价/NaN/Inf记缺失及原因，不前填、不收益零填；0收益本身有效。只需公式所需月端点，不无关要求全部日线。'
    endpoint_ready = {'state': 'BOUNDARY_SCHEMA_COMPATIBLE_PURPOSE_BINDING_REQUIRED',
                      'input': str(boundary_path), 'evidence': 'B已验收月末closeadj用途；本批仅核footer，不计算覆盖或端点数值',
                      'gate': '逐证券窗口完整及历史合格/相关行动区间；长窗不可假定2010起均有历史'}
    daily_ready = {'state': 'DAILY_FIELDS_PRESENT_NEEDS_B_PURPOSE_BATCH',
                   'input': str(daily_path), 'evidence': '原stocks全日线字段存在；现有月边界表不能替代日内窗口或月总量',
                   'gate': 'B需做所选小批日线用途提取、稳定类股/代码有效区间、连续性、单位和可用时间绑定；原stocks无permaticker，不能仅ticker跨历史拼接；不能声称全日线已放行'}
    diagnose = {'primary_draft': '1m条件预测诊断', 'secondary': ['3m', '6m'],
                'method': '先数值验收，再按冻结同资格分数检查覆盖/RankIC/分组毛收益；期限是草案，不能看结果再改'}
    mom = add('OSAP:2026.10:Mom6m', 'Sharadar_Mom6m_closeadj_complete5_v1',
              'prod(1+R_(t-k),k=1..5)-1 = P_(t-1)/P_(t-6)-1',
              {'sign': 1, 'authority': 'OSAP固定Sign=+1；只乘一次'}, 'decimal cumulative total return',
              {'unit': 'calendar months', 'return_months': 't-5..t-1 inclusive', 'returns': 5,
               'price_endpoints': 'E(t-6)..E(t-1)', 'required_endpoints': 6, 'latest_input': 'E(t-1)'},
              shared_missing, lag, ['现有mom12m月末端点/available_after/评分接口'],
              ['将既有固定11月核参数化为5月；不得把6个月名字实现成6个收益'], endpoint_ready,
              ['与JKP ret_6_1在本项目严格同输入版本下共享执行单元MOM5，保留两个来源ID'], diagnose)
    mom['execution_unit'] = 'MOM5_COMPLETE_CLOSEADJ_LAG1'
    mom['differences_from_source'] = ['作者在已存在行把缺ret填0；项目严格缺失不填0，因此是新定义版本，不冒称OSAP精确复制。']
    for sid, j, i, sign, name in [('JKP153:ret_3_1',3,1,1,'RET2'), ('JKP153:ret_6_1',6,1,1,'MOM5'), ('JKP153:ret_60_12',60,12,-1,'REV48')]:
        s = add(sid, f'Sharadar_JKP_ret_{j}_{i}_closeadj_complete_v1',
                f'P_(t-{i})/P_(t-{j})-1 = prod(1+R_m,m=t-{j-1}..t-{i})-1',
                {'sign': sign, 'authority': '原153卡original_expected_sign；ret60另见方向元数据问题R1',
                 'oriented_score_state': 'WAIT_CONTROLLER_DIRECTION_CHOICE' if j == 60 else 'source sign fixed; numerical acceptance still pending'},
                'decimal cumulative total return',
                {'unit': 'calendar months', 'return_months': f't-{j-1}..t-{i} inclusive',
                 'returns': j-i, 'price_endpoints': f'E(t-{j})..E(t-{i})', 'required_endpoints': j-i+1,
                 'history_span_from_score_month': j, 'latest_input': f'E(t-{i})',
                 'source_guard': f'原helper要求ri_x.shift({j})!=0、count>{j}、ret_x.shift({i})非空；count含当前月格，不等独立收益数'},
                shared_missing, lag, ['月末端点适配、同快照closeadj、共同评分接口'], ['参数化月末收益比/完整窗口'],
                endpoint_ready, ['源JKP ret窗口与OSAP近似定义分别保留；不得按名字合并'], diagnose)
        s['execution_unit'] = 'MOM5_COMPLETE_CLOSEADJ_LAG1' if j == 6 else name + '_COMPLETE_CLOSEADJ'
        s['differences_from_source'] = ['JKP原实现先coalesce(ret,0)构造RI再用ret_miss屏蔽部分输出；本项目拒绝窗口缺失，不复制该零填/掩码行为。',
                                      '不需市场收益/RF计算这些固定总收益比；原大函数其他依赖不作为本小算式的无关门槛。']
        if j == 6:
            s['related_versions'] = ['仅在本项目相同完整价格、5收益、日历端点、时钟和缺失合同下alias Mom6m的MOM5单元；原始两源码不认定数值等价。']
        if j == 60:
            s['details']['direction_metadata_conflict'] = {'original_expected_sign': -1, 'current_theme_factor_sign': '1', 'review_request': 'R1', 'raw_calculation_not_blocked': True}
    lr = add('OSAP:2026.10:LRreversal', 'Sharadar_LRreversal_closeadj_months13to36_complete_v1',
             'prod(1+R_(t-k),k=13..36)-1 = P_(t-13)/P_(t-37)-1',
             {'sign': -1, 'authority': 'OSAP固定Sign=-1，低原值优先'}, 'decimal cumulative total return',
             {'unit': 'calendar months', 'return_months': 't-36..t-13 inclusive', 'returns': 24,
              'price_endpoints': 'E(t-37)..E(t-13)', 'required_endpoints': 25,
              'history_span_from_score_month': 37, 'latest_input': 'E(t-13)'},
             shared_missing, lag, ['月末端点核、available_after、同快照与共同评分'],
             ['双边偏移参数(j=37,i=13)，不能误用JKP ret_36_12'], endpoint_ready,
             ['不同于JKP ret_60_12的48月窗口；不同于ret_36_12的端点，均不可合并'], diagnose)
    lr['execution_unit'] = 'REV24_LAG13_COMPLETE_CLOSEADJ'
    lr['differences_from_source'] = ['同Mom6m，项目不复制作者缺ret填0；最早需要t-37的价格，不是只读36个价格。']
    dv = add('OSAP:2026.10:DolVol', 'Sharadar_DolVol_monthsum_splitunits_lag2_log_v1',
             'V_m=sum(V_d for every expected session d in calendar month m); C_m=C_E(m); raw_t=ln(V_(t-2)*abs(C_(t-2)))',
             {'sign': -1, 'authority': 'OSAP固定Sign=-1'}, 'ln(USD trading-share notional/month)',
             {'unit': 'calendar months plus actual sessions', 'latest_input': 'E(t-2)',
              'minimum': '一个完整t-2月的所有实际会话V_d及该月精确末会话C；不是t-2月末单行volume'},
             '缺任一所需日量或月末close记缺失；单日0量保留；全月量=0或价格<=0记LOG_DOMAIN_INVALID，不输出-inf；不填量。',
             lag, ['B OHLCV/volume单位与可用时序适配'], ['完整日历月成交量sum', '月末split-adjusted close', '正域log及lag2'],
             daily_ready, ['不是JKP dolvol_126d均值，也不是真实VWAP成交额；不相互代理'], diagnose)
    dv['execution_unit'] = 'DOLVOL_MONTHSUM_LAG2_LOG'
    dv['differences_from_source'] = ['原monthlyCRSP的vol尺度可能不同；新版本固定Sharadar拆股调整股数，log绝对水平不宣称与CRSP相同。',
                                     '月总量乘月末价是代理量，不能称sum(每日成交额)或真实VWAP。']
    sd = add('TALIB::STDDEV', 'Sharadar_TALIB_STDDEV_totalreturn_21sessions_lagmonth_v1',
             'x_k=r_d for last 21 consecutive sessions ending E(t-1); raw=sqrt(mean(x_k^2)-mean(x_k)^2), optInTimePeriod=21,optInNbDev=1',
             {'sign': None, 'authority': '来源为离散度算子，无股票收益预测方向；不编造低波溢价',
              'oriented_score_state': 'RAW_RISK_DIAGNOSTIC_ONLY_UNTIL_PREDECLARED_HYPOTHESIS'},
             'decimal daily total-return standard deviation, unannualized, population denominator 21',
             {'unit': 'actual trading sessions', 'daily_returns': 21, 'required_consecutive_closes': 22,
              'latest_input': 'E(t-1)', 'source_default': 'n=5；本项目显式参数n=21不是默认值', 'lookback_on_input_returns': 20},
             '22个预定连续会话closeadj正有限且完整；缺值分段并重算预热，不前填；全窗相同日收益输出0有效。浮点负方差只按固定VAR源码容差处理，不能任意abs或截断。',
             lag, ['固定TA STDDEV/VAR算法或经独立复算的同式实现', 'B日线会话与available_after'],
             ['closeadj日收益转换：STDDEV本身不会把价格变收益', '21会话完整窗口与固定数值容差'],
             daily_ready, ['不是JKP rvol_21d：后者固定实现按日历月且以超额收益计；此为21会话原始总收益总体标准差'],
             {'primary_draft': '数值/覆盖/稳定性及风险描述；无来源选股方向', 'secondary': ['若中控另行事前注册方向假设，可提1m预测诊断，3/6m仅预注册辅助'],
              'no_signed_predictive_experiment_yet': True})
    sd['execution_unit'] = 'RETURN_STDDEV21_END_PREVIOUS_MONTH'
    sd['details']['additional_source'] = var_source
    sd['differences_from_source'] = ['通用算子输入选择为日总收益，n显式21；不是原默认n5价格波动，也不是已存在逐股alpha方向。']
    high = add('OSAP:2026.10:High52', 'Sharadar_High52_monthly_max_dailyclose_complete12_v1',
               'H_m=max(C_d,d in expected sessions of month m); raw_t=C_E(t)/max(H_(t-k),k=0..11)',
               {'sign': 1, 'authority': 'OSAP固定Sign=+1'}, 'dimensionless close-to-high-close ratio in (0,1]',
               {'unit': '12 calendar months, not 252 fixed sessions', 'window': 't-11..t inclusive', 'latest_input': 'E(t)',
                'minimum': '12个完整日历月的全部预定会话split-adjusted close，且当月精确末会话必须有值；会话数由日历给出'},
               '所需正有限close全窗完整，无缺月；不将最后现存报价当E(t)；不使用stocks.high；零价无效，0量价格可保留并披露。',
               delayed, ['B split-adjusted close/日历/available_after'],
               ['按月max(日收盘)', '12日历月max', '延后评分/新标签计划'], daily_ready,
               ['不同于日最高high的52周比率，也不声称等于JKP prc_highprc_252d的原样本/价格定义'], diagnose)
    high['execution_unit'] = 'HIGH52_DAILY_CLOSE_MAX12_CURRENT_MONTH'
    high['differences_from_source'] = ['源码p=abs(prc)/cfacpr，月末last非缺值、12月max跳缺且允许部分窗；新版本改为正close精确末会话及完整12月，不声称原版样本相同。',
                                       'Sharadar close已拆股调整，不再除cfacpr，不用含分配的closeadj。']
    mx = add('OSAP:2026.10:MaxRet', 'Sharadar_MaxRet_complete_calendar_month_totalreturn_v1',
             'raw_t=max(r_d,d in every expected trading session of calendar month t)',
             {'sign': -1, 'authority': 'OSAP固定Sign=-1'}, 'decimal daily total return maximum',
             {'unit': 'one complete calendar month', 'latest_input': 'E(t)',
              'minimum': '月t的N_t个完整日收益，需N_t+1个连续closeadj，含月t第一会话之前的前一实际会话；N_t非固定21'},
             '每个预定会话日收益均有效；不默认min15，不缺日跳算max；0收益有效，股票全月零量另作警告不当成交证明。',
             delayed, ['B日历/日收益转换/available_after'], ['完整月日收益最大值', '延后评分/新标签计划'],
             daily_ready, ['并非rmax5均值或月度总收益，也不自动等同STreversal'], diagnose)
    mx['execution_unit'] = 'MAXRET_FULL_CURRENT_MONTH'
    mx['differences_from_source'] = ['作者groupby max仅需>=1个有效日；新版本要求完整会话日收益，不复制宽松部分窗。Sharadar closeadj不声称CRSP ret/退市口径相同。']
    vs = add('OSAP:2026.10:VolSD', 'Sharadar_Nasdaq_VolSD_monthly_volume_complete36_ddof1_v1',
             'V_m=sum(V_d for every expected session in calendar month m); raw_t=sqrt(sum((V_m-mean(V))^2,m=t-35..t)/(36-1))',
             {'sign': -1, 'authority': '来源Sign=-1，仅迁移为新Nasdaq版本事前研究方向，不继承作者效果结论'},
             'snapshot_split_adjusted_shares/month, sample standard deviation of monthly volume',
             {'unit': '36 complete calendar months', 'latest_input': 'E(t)', 'minimum': '36个完整月总量，每月由预定日线量求和；新版本min36、ddof1，非源码36行min24'},
             '按证券和日历月排序；缺日量或缺月记缺失，不跳月凑36观测；0日量及0月量可保留；36月全相同输出0有效；负量非有限量无效。',
             delayed, ['DolVol所需完整月成交量sum可复用', 'B日线volume单位与历史Nasdaq资格'],
             ['按证券完整36日历月sample_std(ddof=1)', '新Nasdaq股票池/断点规则说明及延后时钟'],
             daily_ready, ['原SignalDoc组合Filter=exchcd==1；本项目明确更换Nasdaq合格普通股，不继承NYSE组合结果或排序断点'],
             diagnose, source_formula='固定VolSD.py: rolling_std(vol,window_size=36,min_samples=24).over(permno)；该计算文件不读取exchcd，无NYSE过滤。SignalDoc组合Filter另为exchcd==1。')
    vs['execution_unit'] = 'NASDAQ_VOLUMESD36_COMPLETE_CURRENT_MONTH'
    vs['details'] = {'priority':'deferred after daily volume aggregation accepted',
                     'universe_change':'NYSE作者组合筛选 -> 项目历史Nasdaq普通股；不自动保留NYSE断点；若后续分组则另按项目当期资格冻结。',
                     'source_card_discrepancy':'冻结卡“源码仅NYSE”与固定VolSD.py实际字段/语句不符，见R2；本任务不改旧卡。',
                     'source_sorting':'固定文件没有显式sort；项目必须按证券+日历月排序，不能靠上游碰巧顺序。',
                     'source_ddof':'Polars rolling_std默认ddof=1；项目显式写1，不依赖环境默认。'}
    vs['differences_from_source'] = ['原组合筛选NYSE与项目Nasdaq不同；计算文件本身无NYSE过滤，不把原样本限制当算法禁用。',
                                    '原36观测min24改为完整36个日历月，不将允许部分窗混作完整历史；volume尺度固定Sharadar同快照股数。']
    for s in specs:
        s['evidence_paths'] = matrix[s['source_id']]['evidence_paths']
        s['numerical_acceptance_required'] = ['独立公式/窗口边界样例', '真实用途小样逐点核验，固定输入与计算版本', '缺失/零值/单位/拆股和可用时钟检查']
        s['review_gate'] = {'state':'NO_SOURCE_SEMANTIC_HOLD', 'numeric_preparation':'MAY_PROCEED_SUBJECT_TO_OWN_DATA_GATES',
                            'research_execution':'NOT_AUTHORIZED_BY_THIS_SPECIFICATION'}
        if s['source_id']=='JKP153:ret_60_12':
            s['review_gate']={'state':'HOLD_ORIENTED_SCORE_PENDING_CONTROLLER_R1',
                              'hold_scope':'仅最终方向签发/有向评分与效果执行；原值和长窗正确性准备可推进',
                              'numeric_preparation':'RAW_FORMULA_MAY_PROCEED_SUBJECT_TO_HISTORY_GATE',
                              'new_evidence':'themes.csv实际subtheme_sign=-1,theme_sign=1,factor_sign=1；固定load_themes代码用三者乘积，方向为-1。交主控独立复核，不自行解除HOLD。'}
        if s['source_id']=='OSAP:2026.10:VolSD':
            s['review_gate']={'state':'HOLD_ORIGINAL_SOURCE_EQUIVALENCE_CLAIM_PENDING_CONTROLLER_R2',
                              'hold_scope':'仅旧卡源码仅NYSE表述及原作者组合/计算等同性声明；新Nasdaq明确版本不因此全局阻断',
                              'numeric_preparation':'NEW_NASDAQ_FORMULA_MAY_PROCEED_SUBJECT_TO_DAILY_VOLUME_AND_HISTORY_GATES'}
    # Small pure-arithmetic probes only. They intentionally use no market panel.
    probes = {}
    prices = {-71:100.}
    for m in range(-70,2):
        prices[m] = prices[m-1]*(1+.001*(1+(m+70)%11))
    for name,j,i in [('MOM5',6,1),('RET2',3,1),('REV24',37,13),('REV48',60,12)]:
        compound = math.prod(1 + (prices[m]/prices[m-1]-1) for m in range(-j+1,-i+1))-1
        endpoint = prices[-i]/prices[-j]-1
        probes[name] = {'returns': j-i, 'compound': compound, 'endpoint': endpoint,
                        'pass': math.isclose(compound, endpoint, rel_tol=1e-12, abs_tol=1e-12)}
    probes['LR_off_by_one_guard'] = {'pass': next(s for s in specs if s['source_id'].endswith(':LRreversal'))['window_and_minimum_history']['required_endpoints'] == 25 and not math.isclose(prices[-13]/prices[-37]-1,prices[-12]/prices[-36]-1,abs_tol=1e-10),
                                    'meaning': '24收益需25端点，分母t-37；不是按36月名字选分母'}
    sd_values = [0.,.01,-.01]*7
    sd_pop = math.sqrt(sum(x*x for x in sd_values)/21-(sum(sd_values)/21)**2)
    probes['STDDEV_population21'] = {'actual': sd_pop, 'expected': math.sqrt(2/3)*.01, 'pass': math.isclose(sd_pop, math.sqrt(2/3)*.01,abs_tol=1e-15)}
    constant=[.01]*21
    const_mean=math.fsum(constant)/21
    const_sd=math.sqrt(math.fsum((x-const_mean)**2 for x in constant)/21)
    probes['STDDEV_constant_returns_zero'] = {'pass': math.isclose(const_sd,0.,abs_tol=1e-17), 'actual':const_sd,'expected': 0.0, 'meaning': '纯公式相同输入总体方差为0，未调用固定C库'}
    probes['High52_includes_current_month_close_not_high'] = {'pass': math.isclose(90/max([80]*11+[100]),.9), 'expected': .9,
                                                              'meaning': '当月最高收盘100、末收90；即使日high120也不入式'}
    probes['DolVol_lag_monthsum_not_last_daily_volume'] = {'pass': math.isclose(math.log(sum([10,20,0])*2),math.log(60)), 'expected': math.log(60)}
    v=list(range(1,37)); mean=math.fsum(v)/36
    volsd=math.sqrt(math.fsum((x-mean)**2 for x in v)/35)
    probes['VolSD_sample_ddof1']={'actual':volsd,'expected':math.sqrt(111),'pass':math.isclose(volsd,math.sqrt(111),abs_tol=1e-12)}
    # Known example dates illustrate the clock inequality without generating labels.
    cal_path=ROOT/'研究数据/纳斯达克免费数据获取_2026-11-30/derived/XNAS_alias_schedule_1971_2026.csv.gz'
    calendar_source=record_source(cal_path)
    with gzip.open(cal_path,'rt') as f:
        calendar_example={r['session_date']:r for r in csv.DictReader(f) if r['session_date'] in {'2025-01-31','2025-02-03','2025-02-04'}}
    old_score=datetime.fromisoformat(calendar_example['2025-01-31']['close'])+timedelta(seconds=1)
    available=datetime.fromisoformat(calendar_example['2025-02-03']['close'])
    delayed_score=available+timedelta(seconds=1)
    entry_open=datetime.fromisoformat(calendar_example['2025-02-04']['open'])
    probes['current_month_clock_cannot_use_old_schedule'] = {
        'input_end': '2025-01-31T21:00:00Z', 'old_score': '2025-01-31T21:00:01Z',
        'B_available_after': '2025-02-03T21:00:00Z', 'proposed_delayed_score': '2025-02-03T21:00:01Z',
        'proposed_entry_open': '2025-02-04T14:30:00Z', 'calendar_example_not_generated_plan': True,
        'calendar_source':calendar_source,
        'pass': old_score < available < delayed_score < entry_open}
    save('specs.json', {'common_contract': scope, 'specs': specs})
    review_requests = [{
        'id': 'R1', 'source_id': 'JKP153:ret_60_12',
        'question': '原153卡original_expected_sign=-1而current_theme_factor_sign=+1。请核固定factor_details.xlsx与theme元数据：它们是否分别为论文预期方向和主题定向、是否已经乘方向？',
        'evidence': {'card_path': str(CAT/'literature/jkp153_root_reviewed_v3.json'), 'card_id': 'JKP153:ret_60_12', 'implementation': jkp_source},
        'proposed_handling': 'raw=P[t-12]/P[t-60]-1不受影响；项目建议按original_expected_sign=-1但待主控裁定，不先输出有向效果结论。',
        'scope': '仅方向元数据语义，不重审全论文、不外发付费原表；由主控决定是否安排跨厂商只读审查',
    }, {'id':'R2','source_id':'OSAP:2026.10:VolSD',
         'question':'冻结卡写“源码仅NYSE”并列exchcd为输入，但固定VolSD.py仅select permno/time_avail_m/vol且无exchange过滤；SignalDoc组合Filter为exchcd==1。请定点核这是组合筛选而非计算函数限制。',
         'evidence':next(s['source_evidence'] for s in specs if s['source_id']=='OSAP:2026.10:VolSD'),
         'proposed_handling':'保留旧卡只读，在新规格明示原组合NYSE/新Nasdaq版本及完整窗差异；无需为此阻断新版本原料或算式验收。',
         'scope':'由中控统一安排只读源码/文档语义审查，不外发付费表，不全库追溯'}]
    theme_path=CAT/'literature/sources/jkp/src/jkp/data/resources/themes/themes.csv'
    theme_evidence=record_source(theme_path,[[1,1],[384,384]])
    xlsx_path=CAT/'literature/sources/jkp/src/jkp/data/resources/factor_details.xlsx'
    receipts[str(xlsx_path)]={'sha256':digest(xlsx_path),'bytes':xlsx_path.stat().st_size}
    sig_path=Path(osap['OSAP:2026.10:VolSD']['sources']['signal_doc']['local_path'])
    sig_evidence=record_source(sig_path,[[1,1],[165,165]])
    locations={
        'R1':{'source_id':'JKP153:ret_60_12',
              'frozen_card':{'path':str(CAT/'literature/jkp153_root_reviewed_v3.json'),
                             'lines':{'theme_metadata':[1603,1611],'original_direction':[1640,1643],'factor_details_locator':[1671,1672]}},
              'original_direction_source':{'path':str(xlsx_path),**receipts[str(xlsx_path)],
                                           'sheet':'details','source_id_cell':'D28','source_id_value':'ret_60_12',
                                           'direction_header_cell':'M1','direction_cell':'M28','direction_value':-1,
                                           'xlsx_xml_member':'xl/worksheets/sheet1.xml'},
              'theme_metadata_source':theme_evidence,
              'theme_row':{'line':384,'characteristic':'ret_60_12','subtheme_sign':-1,'theme_sign':1,'factor_sign':1,'version':'v1.0'},
              'direction_composition_code':record_source(CAT/'literature/sources/jkp/src/jkp/data/aux_functions.py',[[10040,10047],[10063,10074]]),
              'observed_interpretation':'load_themes按三个sign相乘，-1*1*1=-1，与Excel M28一致；factor_sign=+1单独不是最终方向。交中控独立核后解除有向分数HOLD。'},
        'R2':{'source_id':'OSAP:2026.10:VolSD',
              'fixed_calculator':record_source(osap['OSAP:2026.10:VolSD']['sources']['implementation']['local_path'],[[30,36],[40,50]]),
              'portfolio_filter_source':sig_evidence,
              'signal_doc_row':{'line':165,'Acronym':'VolSD','Filter':'exchcd==1','Detailed Definition':'Rolling standard deviation of monthly trading volume (vol) over the past 36 months (require at least 24 observations). Include only NYSE stocks.'},
              'frozen_card':{'path':str(CAT/'osap/osap_331_source_cards_v1.0.0.json'),
                             'lines':{'formula_nyse_claim':[35437,35443],'portfolio_filter':[35505,35511]}},
              'observed_interpretation':'固定计算文件select仅permno/time_avail_m/vol并执行rolling_std；NYSE条件位于SignalDoc组合Filter/文字定义。尚不扩张为上游全部数据或原组合已复现。'}
    }
    for request in review_requests:
        request['exact_locations']=locations[request['id']]
    save('source_review_locations.json',locations)
    dependencies = {
        'version': scope['version'], 'status': 'SPECIFICATION_DELIVERY_WITH_PURPOSE_GATES',
        'selected_source_ids': [s['source_id'] for s in specs], 'selected_count': len(specs),
        'unique_project_execution_units': len({s['execution_unit'] for s in specs}),
        'priority': ['Mom6m + JKP ret_6_1共用MOM5；ret_3_1同月末端点核',
                     'LRreversal与ret_60_12先核长窗有无，不为早年历史不足伪造回填；ret60方向待R1',
                     'B用途小样放行后接DolVol和STDDEV21，沿用滞后评分时钟',
                     'High52与MaxRet接CURRENT_MONTH_DELAYED；VolSD另立Nasdaq完整36月量版本并靠后，另建标签日程，不改首对'],
        'data_inputs_observed': footers,
        'history_limit': '月边界文件footer最早2008-01-02；不足以为2010起所有证券生成t-37/t-60历史。原stocks footer最早1997-12-31，可由B按用途提取更早历史；本批未扫描覆盖或补数据。',
        'reuse': {'B_adapter': adapter, 'existing_monthly_kernel': legacy,
                 'first_pair_formal_contract': {'path':str(CTRL/'首批正式执行合同_v1.json'), **receipts[str(CTRL/'首批正式执行合同_v1.json')]},
                 'label_policy': '复用独立评分/label计划/财富/缺失接口；新factor/version必须新键与trial，延后组必须重建entry/exit计划'},
        'new_work_required': ['参数化月端点收益核及严格完整窗口', 'B完整月日线量和close用途小样',
                              '日closeadj收益转换与21会话STDDEV', '12月最高日收盘和完整月MaxRet',
                              '延后评分clock/schedule及资格as-of绑定', '独立真实小样数值接受后才提效果实验'],
        'exact_computation_aliases': [{'source_ids': ['OSAP:2026.10:Mom6m','JKP153:ret_6_1'],
                                        'execution_unit': 'MOM5_COMPLETE_CLOSEADJ_LAG1',
                                        'conditions': '相同快照、类股、P端点t-6..t-1、严格完整与缺失政策、时钟；raw计算一次，源ID和原作者语义独立保留'}],
        'excluded_examples': [{'source_id':'JKP153:rvol_21d', 'reason':'A状态缺核心RF，固定作者窗口是日历月非21会话；不伪装STDDEV21与其等价'},
                              {'source_id':'OSAP:2026.10:STreversal', 'reason':'当月收益同样需延后时钟；本批未选，不能塞入首对旧时钟'}],
        'source_code_review_requests': review_requests,
        'source_review_locations':str(OUT/'source_review_locations.json'),
        'source_semantic_hold_scope':{'JKP153:ret_60_12':'仅有向评分签发；原值准备可继续',
                                      'OSAP:2026.10:VolSD':'仅原源等同表述；明确新Nasdaq版本数值准备可继续'},
        'other_source_ids_without_semantic_hold':[s['source_id'] for s in specs if s['review_gate']['state']=='NO_SOURCE_SEMANTIC_HOLD'],
        'resolved_code_details': ['High52为每日收盘max后月高滚动，不是日high；项目额外完整窗条件已明示',
                                  'LR源码lag13..36含24个月收益，价格分母t-37已明确',
                                  'JKP helper文档称分母>0但代码!=0；项目正价格合同满足更严格正域，故不阻断。',
                                  'DolVol是两月滞后月总量×月末价的log，不是6个月均成交额；log零域明确隔离。'],
        'not_done': ['全期因子数值', '标签生成', 'IC/分组/回测/全量重扫', '外部模型或新委派', '付费/下载/凭据/浏览器/外部写入'],
    }
    save('dependency_plan.json', dependencies)
    save('formula_checks.json', {'status':'PASS' if all(v['pass'] for v in probes.values()) else 'ISSUES',
                                 'scope':f'{len(probes)}个微型纯算式/端点/实际日历时钟探针；非逐股数据或固定库数值验收', 'checks':probes})
    checks = {
        'ten_unique_active_source_ids': len(specs)==len({s['source_id'] for s in specs})==10 and all(matrix[s['source_id']]['data_support_status'] in {'可支持','需适配'} for s in specs),
        'all_fields_exist_in_observed_daily_schema': all(f['field'].split('.')[-1] in footers['daily_source']['columns'] for s in specs for f in s['input_fields']),
        'nine_units_for_ten_ids': dependencies['unique_project_execution_units']==9,
        'high52_and_maxret_use_delayed_clock': all(s['clock_profile']==delayed and not s['clock']['first_pair_clock_reusable'] for s in specs if s['source_id'] in {'OSAP:2026.10:High52','OSAP:2026.10:MaxRet'}),
        'stddev_direction_not_invented': next(s for s in specs if s['source_id']=='TALIB::STDDEV')['direction']['sign'] is None,
        'all_tiny_formula_probes_pass': all(v['pass'] for v in probes.values()),
        'no_effects_or_labels_claimed': all(s['research_conclusion']=='尚未产生' and not s['effect_or_labels_executed'] for s in specs),
        'two_local_holds_eight_unaffected_specs': len(dependencies['other_source_ids_without_semantic_hold'])==8 and sum(s['review_gate']['state'].startswith('HOLD_') for s in specs)==2,
        'precise_review_sources_exist': all(Path(locations[k][field]['path']).is_file() for k,field in [('R1','original_direction_source'),('R1','theme_metadata_source'),('R1','direction_composition_code'),('R2','fixed_calculator'),('R2','portfolio_filter_source')]),
        'all_frozen_A_files_unchanged': all(digest(p)==h for p,h in frozen.items()),
    }
    save('validation_result.json', {'status':'PASS' if all(checks.values()) else 'ISSUES','checks':checks,
                                    'passed':sum(checks.values()),'total':len(checks),'source_ids':len(specs),
                                    'formula_probes':len(probes),'execution_units':dependencies['unique_project_execution_units'],
                                    'frozen_A_hashes':frozen,'meaning':'规格结构和纯算式检查，不是用途数据/运行/方向或预测通过'})
    save('input_manifest.json', {'code_sha256':digest(__file__), 'files':receipts,
                                'parquet_footer_only':footers, 'command':sys.executable+' '+str(Path(__file__).resolve()),
                                'large_files_not_rehashed':True})
    assert all(checks.values())
    print(json.dumps({'status':'PASS_SPEC_STRUCTURE_WITH_PURPOSE_GATES','specs':len(specs),
                      'units':dependencies['unique_project_execution_units'],'formula_checks':len(probes),
                      'validation':str(OUT/'validation_result.json'),'review_requests':len(review_requests)},ensure_ascii=False,indent=2))


if __name__ == '__main__':
    main()
