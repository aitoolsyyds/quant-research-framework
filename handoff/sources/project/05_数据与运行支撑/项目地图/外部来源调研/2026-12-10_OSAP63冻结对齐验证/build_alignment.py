"""Build one evidence row for each frozen OSAP definition; no production mutation."""
import collections
import csv
import hashlib
import json
import pathlib
import zipfile

OUT=pathlib.Path(__file__).resolve().parent
ROOT=OUT.parents[3]
BOARD=ROOT/'02_因子研究与量化选股'
STAGE=BOARD/'研究推进_2026-12-01/阶段6并行演算_2026-12-01_v1'
DATA=BOARD/'数据备份/OSAP_2026.10'
CODE=next((DATA/'公式源码/解压源码').glob('CrossSection-*'))


def readcsv(name):return list(csv.DictReader((OUT/name).open(encoding='utf-8-sig')))
def load(path):return json.loads(path.read_text())


def main():
    catalog=load(STAGE/'D_REAL统一计算入口_v46/catalog.json')['records']
    specs=load(STAGE/'D_财报155上下文缺失与合并修复_v31/specs.json')['records']
    coverage=load(OUT/'逐列覆盖与公开样本.json')
    existing={r['定义ID']:r for r in readcsv('AAPL202012_既有冻结结果与OSAP对照.csv')}
    checks={r['定义ID']:r for file in ['月收益15项_固定核单点对照.csv','日收益2项_固定核单点对照.csv'] for r in readcsv(file)}
    exact_finance={'CapTurnover_q','saleinv','salerec','ChTax','AssetGrowth','AssetGrowth_q','ChInv','DelLTI','ChNCOA','currat','quick','SurpriseRD','rd_sale_q'}
    near_finance={'pchcurrat','pchquick','sgr_q'}
    distinctive={
        'FirmAge':'作者从完整CRSP历史计月龄，并剔除1926起始边界；本地从供应商历史计数，1997左截断者保留HELD/NULL。AAPL公开481，本地因左截断为空。',
        'FirmAgeMom':'年龄起点、5美元过滤后的年轻五分位参考总体不同；同一股票也可能被另一总体剔除。',
        'MomRev':'作者全样本6月/36月动量五分位交叉；本地202012 Nasdaq完整参考池、严格质量与缺失状态。',
        'MomVol':'作者CRSP成交量与全样本动量十分位/成交量三分位；本地Nasdaq与拆股调整量。AAPL单点7相同不能证明横截面等价。',
        'MeanRankRevGrowth':'作者全Compustat月内收入增长序数排名及5年加权；本地Nasdaq/Sharadar完整历史参考池，未知成员可使全池HELD。',
        'RDAbility':'作者Compustat年度公司键、8期回归与研究支出频率分组；本地ARY/USD历史与参考池/可用时点不同。',
        'BetaTailRisk':'尾部因子由市场总体的5%极端日回报构造；本地质量限定的Sharadar总体/价格指数收益，回归输入并不相同。',
        'VolumeTrend':'作者60行滚动OLS/60历月均量，并对全发布样本做1/99全局trim；本地拆股调整月量且明确不做global trim。',
        'BidAskSpread':'作者SAS使用CIZ价格状态屏蔽bid/ask-average日及坏量/高低区间；本地共享高低价估计缺该quote-status过滤，不能凭同名等价。',
    }
    rows=[];traces={}
    archive=DATA/'公式源码/CrossSection-v2.1.0.zip'
    with zipfile.ZipFile(archive) as z:
        members={n.split('/',1)[1]:n for n in z.namelist() if '/' in n}
        for sid,record in catalog.items():
            if not sid.startswith('OSAP:') or sid.endswith((':Price',':STreversal')):continue
            name=sid.split(':')[-1];filename='ZZ1_currat_pchcurrat.py' if name in {'currat','pchcurrat'} else name+'.py'
            source=next((CODE/'Signals/pyCode').rglob(filename));body=source.read_bytes();relative=str(source.relative_to(CODE));assert body==z.read(members[relative]),'source differs from archived upstream'
            assert record['source_version']==CODE.name.split('CrossSection-')[-1]
            lines=body.decode().splitlines();signal=next((i for i,line in enumerate(lines) if 'signal construction' in line.lower()),0)
            spec=specs.get(sid,{});source_entry=spec.get('source_entry')or{};pin=source_entry.get('source_file')
            if pin:assert hashlib.sha256(body).hexdigest()==pin['sha256']
            trace={'author_source_path':str(source.resolve()),'sha256':hashlib.sha256(body).hexdigest(),'equals_archived_source':True,'signal_section':[{'line':i+1,'text':line} for i,line in enumerate(lines) if i>=signal],'frozen_catalog':record,'frozen_fiscal_spec':spec}
            traces[sid]=trace
            c=coverage[name];ex=existing.get(sid);check=checks.get(sid)
            if name=='High52':
                group='1_优先采用候选_固定核12组有依据';diff='同为拆股调整收盘价/本月及前11历月最高收盘价；固定纯核12组跨供应商样本差≤5.27e-8。仅该范围有证据，仍需项目全市场身份与历史范围交接。';numeric='3股×4月固定核与真实缓存重验；12/12满足既有专项1e-6诊断标准；非全市场验收'
                action='可先针对已核证券月份读取现成值，免重算；尚不能把整个冻结High52全历史标为替代通过'
            elif name in exact_finance|near_finance:
                group='2_优先扩样候选_财报单点吻合';diff='年度/季度财务公式及字段角色已对照；AAPL202012'+('有限数值完全相同' if name in exact_finance else '仅浮点尾差')+'。其余证券、财报修订/时点及字段映射不能由一个样本推广。';numeric='AAPL202012既有冻结值='+ex['本地值']+'；OSAP='+ex['OSAP值']+'；绝对差='+ex['绝对差']
                action='保留为下一轮多证券多期验证优先项；单点不等于整列可直接覆盖，暂不追加生产计算'
            elif name in distinctive:
                group='4_明确输入或总体处理不同';diff=distinctive[name];numeric='AAPL202012：'+str(ex or '未有同身份既有结果；只确认公开非空样本')
                action='可直接取发布数值作独立外部信号；保持当前冻结定义时不能原样覆盖，先保留独立版本'
            elif record['batch_id']=='FISCAL162':
                group='3_实读数值有差异_尚不能直接替换';diff='AAPL202012既有冻结财务值与OSAP值不相同；原生字段、财报合并/版本/时钟待归因；差异不表示任一方公式算错。';numeric='AAPL202012既有冻结值='+ex['本地值']+'；OSAP='+ex['OSAP值']+'；绝对差='+ex['绝对差']
                action='可取外部数值省算其版本；若坚持原冻结版本，不能直接覆盖'
            else:
                assert check is not None,name
                group='3_实读数值有差异_尚不能直接替换';diff='冻结核用已缓存Sharadar价格指数回报，OSAP用CRSP回报；窗口参数保留，但单点数值已有差异，不能仅按因子名替换。';numeric='AAPL202012固定纯核有界对照：绝对差='+check['绝对差']+'；非生产重跑'
                action='可作为独立CRSP口径来源减少后续计算；尚不视为原冻结版等价'
            if name in near_finance:assert float(ex['绝对差'])<=6e-17
            rows.append({'定义ID':sid,'作者列':name,'公开文件':c['file'],'作者代码URL':'https://github.com/OpenSourceAP/CrossSection/blob/9f053398c4995651d822e90d81526d0644c6f3e5/'+relative,'作者源码本地':str(source.resolve())+':'+str(signal+1),'源码与原归档一致':True,'冻结项目版本':record['effective_project_version'],'冻结参数':json.dumps(record['parameters'],ensure_ascii=False),'本地冻结组件':record['component_path'],'财报模型':spec.get('model','不适用'),'公式或口径差异':diff,'2010_2025公开有限值数':c['finite'],'有有限值的月份数':c['months_with_finite'],'首月':c['first_month'],'末月':c['last_month'],'202512公开有限值数':c['finite_202512'],'数值验证':numeric,'采用分组':group,'应用建议':action,'时点边界':'发布文件只有permno/yyyymm；2026快照非历史当日收到的版本；须保留月末形成/下一会话及研究时钟假设','身份边界':'AAPL202012仅小样有来源对齐；全市场有效区间PERMNO→项目证券桥未验','正式整列替代验收':'未通过或未完成；不得将本表当527正式补算入账'})
    assert len(rows)==63 and len({r['定义ID'] for r in rows})==63
    with (OUT/'OSAP63_冻结逐项对齐与应用判断.csv').open('w',encoding='utf-8-sig',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(rows[0]));w.writeheader();w.writerows(rows)
    (OUT/'63项定义与源码证据.json').write_text(json.dumps(traces,ensure_ascii=False,indent=2))
    counts=dict(collections.Counter(r['采用分组'] for r in rows))
    (OUT/'逐项判断统计.json').write_text(json.dumps({'count':63,'groups':counts,'numeric_definition_evidence':61,'remaining_two_numeric_limit':'BidAskSpread与VolumeTrend已有明确输入/过滤规则差异，本轮未造同身份数值对照；两项公开列和非空数值已实读','full_market_replacement_accepted':0,'point_match_is_not_series_acceptance':True},ensure_ascii=False,indent=2))
    print(json.dumps(counts,ensure_ascii=False))


if __name__=='__main__':main()
