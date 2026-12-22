"""从冻结清单、官方字段表和本轮公开实读证据生成全量对应表。"""
import collections
import csv
import hashlib
import json
import pathlib
import re

OUT = pathlib.Path(__file__).resolve().parent
ROOT = OUT.parents[3]
INPUT = ROOT / '02_因子研究与量化选股/公开替代方案调研_2026-12-05/527研究优先级_只读调研_20261205_v1/527项研究优先级与证据.csv'
CATALOG = ROOT / '02_因子研究与量化选股/研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1/D_REAL统一计算入口_v46/catalog.json'


def main():
    frozen = list(csv.DictReader(INPUT.open(encoding='utf-8-sig')))
    ids = [r['定义ID'] for r in frozen]
    original = json.loads(CATALOG.read_text())['records']
    assert len(ids) == len(set(ids)) == 527 and set(ids) == set(original)
    assert sum(int(r['输出分量数']) for r in frozen) == 578
    osap = json.loads((OUT / 'OSAP_公开文件实读证据.json').read_text())
    jkp_chars = set((OUT / 'jkp_characteristics_current.csv').read_text().splitlines()[1:])
    twelve = json.loads((OUT / 'twelve_catalog.json').read_text())['data']
    taapi_text = json.loads((OUT / 'taapi_官方文档检索快照.json').read_text())
    taapi = set(re.findall(r'【\d+†([a-z0-9_]+)】', taapi_text))
    taapi_alias = {'AC':'accosc','ALLIGATOR':'williamsalligator','COPPOCK':'coppockcurve','DONCHIAN':'donchianchannels','EMV':'eom','KC':'keltnerchannels','MASSI':'mass','HA':'heikinashicandles','RMA':'wilders'}
    twelve_alias = {'HA':'heikinashicandles','T3':'t3ma','KC':'keltner','MCGD':'mcginley_dynamic','LINEARREG_ANGLE':'linearregangle','LINEARREG_INTERCEPT':'linearregintercept','LINEARREG_SLOPE':'linearregslope','PERCENTB':'percent_b'}
    av = set('SMA EMA WMA DEMA TEMA TRIMA KAMA MAMA VWAP T3 MACD MACDEXT STOCH STOCHF RSI STOCHRSI WILLR ADX ADXR APO PPO MOM BOP CCI CMO ROC ROCR AROON AROONOSC MFI TRIX ULTOSC DX MINUS_DI PLUS_DI MINUS_DM PLUS_DM BBANDS MIDPOINT MIDPRICE SAR TRANGE ATR NATR AD ADOSC OBV HT_TRENDLINE HT_SINE HT_TRENDMODE HT_DCPERIOD HT_DCPHASE HT_PHASOR'.split())
    intrinio = dict(AD='adi', ADX='adx', AO='ao', ATR='atr', BBANDS='bb', CCI='cci', CMF='cmf', DONCHIAN='dc', DPO='dpo', EMV='eom', EFI='fi', ICHIMOKU='ichimoku', KC='kc', KST='kst', MACD='macd', MFI='mfi', MASSI='mi', NVI='nvi', OBV='obv', RSI='rsi', SMA='sma', STOCH='sr', TRIX='trix', TSI='tsi', ULTOSC='uo', VORTEX='vi', PVT='vpt', VWAP='vwap', WILLR='wr')
    eodhd = {n:n.lower() for n in 'SMA EMA WMA RSI STDDEV STOCHRSI ADX MACD ATR CCI SAR BBANDS'.split()}
    eodhd.update(STOCH='stochastic',LINEARREG_SLOPE='slope',DX='dmi')
    # Intrinio 的确切文档入口必须存在；不依据经验补写端点。
    intrinio_html = (OUT / 'intrinio_docs.html').read_text()
    assert all(f'get_security_price_technicals_{v}_v2' in intrinio_html for v in intrinio.values())
    rows, providers = [], collections.Counter()
    for r in frozen:
        ident, family = r['定义ID'], r['来源']
        name = ident.split(':')[-1]
        sources, urls, codes = [], [], []
        status, cost, actual, gap = '', '', '', ''
        if family.startswith('JKP'):
            assert name in jkp_chars
            status = 'B_有权限的作者版预计算逐股值候选'
            sources = ['JKP/WRDS']; codes = [name]
            urls = ['https://raw.githubusercontent.com/bkelly-lab/jkp-data/main/src/jkp/data/resources/characteristics.csv','https://jkpfactors.com/jkp-wrds-guide']
            cost = '机构/WRDS权限；官方指南要求CRSP和Compustat；未核用户权益；非商业许可与底层合同须并核'
            actual = '当前官方404项字段名清单匹配；未连接WRDS或读取该列数值'
            gap = '实际表字段、USA日期/非空覆盖、许可、permno身份与本地Sharadar版本定义/时点/复权差异'
        elif family == 'OSAP':
            table = next((k for k,v in osap.items() if name in v['columns']), None)
            if table:
                status = 'A_免费公开作者版逐股值文件有列'
                sources = [f'OSAP/{table}']; codes = [name]; urls = [osap[table]['url']]
                cost = '免费匿名下载；官方数据CC BY 4.0，注明作者与版本'
                actual = f'本轮HTTP206实读{table} Parquet schema有列；仅Mom12m/AssetGrowth_q另读3行非空样本，其余列未逐值抽验'
                gap = '逐列日期/非空覆盖、作者版与冻结本地版等价、permno历史映射、时点及修订版本'
            else:
                status = 'D_作者公开面板缺列'
                sources = ['OSAP']; codes = [name]; urls = ['https://huggingface.co/datasets/OpenSourceAP/CrossSection/blob/main/README.md']
                cost = '公开文件缺Price/STreversal；完整工具从有权CRSP取回，不是无条件免费面板'
                actual = 'Predictors/Placebos实际schema均无此列'
                gap = '需现有已许可本地行情或有权CRSP；不能把价格/短期收益的原料当成现成因子交付'
        elif family == 'TALIB':
            t = twelve_alias.get(name, name.lower())
            a = taapi_alias.get(name, name[3:].lower() if name.startswith('CDL') else name.lower())
            if t in twelve and twelve[t].get('enable'):
                sources.append('Twelve Data'); codes.append(t); urls.append('https://api.twelvedata.com/technical_indicators')
            if a in taapi:
                sources.append('TAAPI'); codes.append(a); urls.append('https://taapi.io/documentation/historical-values/')
            if name in av:
                sources.append('Alpha Vantage'); codes.append(name); urls.append('https://www.alphavantage.co/documentation/#'+name.lower())
            if name in intrinio:
                sources.append('Intrinio'); codes.append(intrinio[name]); urls.append('https://docs.intrinio.com/documentation/web_api/get_security_price_technicals_'+intrinio[name]+'_v2')
            if name in eodhd:
                sources.append('EODHD'); codes.append(eodhd[name]); urls.append('https://eodhd.com/financial-apis/technical-indicators-api')
            if sources:
                status = 'C_官方目录有服务器计算候选_冻结口径未验'
                cost = 'Twelve/AV有免费限额及付费；TAAPI美股为付费档；Intrinio订阅权益另核；见来源价格表'
                actual = '官方目录/端点名确认；本轮只有Twelve日RSI14 AAPL及AV周RSI10 IBM公开demo返回真实数值；其他端点未调用'
                gap = '冻结参数全部可表达性、输出分量、TA兼容/unstable/自动稳定、底层复权/成交量、历史深度/退市/许可；名称或别名映射不证明公式等价'
            else:
                status = 'E_本轮未找到该定义的明确现成值端点'
                cost = '不建议为未确认字段购买；FactSet自定义公式仅后续询价候选'
                actual = '已逐项对照Twelve启用目录、TAAPI官方文档目录、AV完整技术目录与Intrinio端点'
                gap = '未找到不等于不存在；可复用现有本地冻结程序，或待供应商提供字段与样本'
            for provider in sources: providers[provider] += 1
        else:
            status = 'E_未证实符合冻结口径的美股现成面板'
            cost = 'Qlib/公式库代码可复用；BigQuant/FactSet自定义计算须另核权益，未证明免计算'
            actual = '核过Qlib数据层、BigQuant市场字段、QC已算因子、公开US Alpha158候选；未取得本项目股票池/参数/时点对应的数值文件'
            gap = 'QLIB冻结表达式有特定归一化/lag59/窗口5；Formulaic需同一历史横截面排名；A股数值、别的股票池或预归一化不能直接代替'
            urls = ['https://qlib.readthedocs.io/en/latest/component/data.html','https://bigquant.com/doc/data_features.html','https://www.quantconnect.com/docs/v2/writing-algorithms/datasets/quantconnect/factors']
        rows.append({'定义ID':ident,'中文说明':r['中文说明'],'来源家族':family,'输出分量数':r['输出分量数'],'冻结参数':r['冻结参数'],'冻结本地版本':r['本地项目版本'],'本地输入字段':r['本地输入字段'],'核查结论':status,'候选来源':' | '.join(sources),'来源列或端点':' | '.join(codes),'证据URL':' | '.join(urls),'费用与许可':cost,'本轮实际验证':actual,'仍需核对':gap,'能否现在替换正式冻结值':'否；未完成数值/身份/时点等价验收','本项目已验收':'否；本轮为外部来源调查','官方原定义证据':r['公式或定义证据URL']})
    target = OUT / '冻结527_逐项现成值与远程计算核查.csv'
    with target.open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    counts=collections.Counter(x['核查结论'] for x in rows)
    summary={'definitions':len(rows),'components':sum(int(x['输出分量数']) for x in rows),'frozen_ids_match_original':True,'categories':dict(counts),'provider_catalog_matches_not_acceptance':dict(providers),'technical_no_confirmed_endpoint':[x['定义ID'] for x in rows if x['来源家族']=='TALIB' and x['核查结论'].startswith('E')],'input_sha256':hashlib.sha256(INPUT.read_bytes()).hexdigest(),'matrix_sha256':hashlib.sha256(target.read_bytes()).hexdigest(),'scope':'只读官方文档、公开schema和限量公开样本；不重算、不买订阅、不安装、不接生产；调查覆盖全部527，数值替代验收未完成'}
    (OUT/'核查统计与完整性.json').write_text(json.dumps(summary,ensure_ascii=False,indent=2))
    print(json.dumps(summary,ensure_ascii=False,indent=2))


if __name__ == '__main__': main()
