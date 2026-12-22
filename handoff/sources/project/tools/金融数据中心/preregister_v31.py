"""Research-only, pre-outcome study specification. No return reader or execution authority."""
from pathlib import Path
from tempfile import TemporaryDirectory
from center import M,check,read,write,guard,sha,external_output_lock,now
from research_v31 import TASKS,MANUAL,registry,register
from research_v3 import VARIANTS

HERE=Path(__file__)
ROOT=M/'V3.1独立收益标签'
DEST=ROOT/'五榜预注册-r1'
REPORT=DEST/'预注册回执.json'
METHODS=(
    ('long','momentum_12_1','12–1 个月动量，高值优先'),
    ('long','gross_profit_assets','毛利／总资产，高值优先'),
    ('long','equal_weight','两项平均秩百分位各占一半，高值优先'),
    ('short','roc10_trend','十个交易日价格变化率，高值优先'),
    ('short','roc10_reversal','十个交易日价格变化率，低值优先，仍为做多观察'))
BINDINGS={
  TASKS:'cc856919aa74a2a7e04e81e9bab47585c823420e7c57d6d551ed9d906e274f49',
  MANUAL:'3b204c24f86057461bc71d6eab92809b3af5708e217fe3caa3d32714c1a27553',
  ROOT/'41dda365f091c489/八种期限观察日历.json':'9a802baa23d58fbb904432dc20cc2f78f6d9013d728ee3f139c2a7dc429867ab',
  ROOT/'c9144971f5071687/逐股观察键.json':'9e7bc750302169a104a4af4288db91f5af4be7bc2143ca09f5813f4fc0155c23',
  ROOT/'0412f4a29057dec4/独立复验与端点缺口归因.json':'c2d78fb7ffa7bb827b149cfe8285ef5c4ba0e12ad49f6600baa9a4414af61e80',
  M/'V3.1研究输入/632326ae87020821/交易所归属独验与资格例外.json':'f5670e079ab2b6dfda1553a5a139d8ecbffb89a696736b7030c9831cadadf6ec'}


def protocol():
    return dict(version='v31-hypotheses-r1',purpose='隔离研究，预先确定五个主检验。旧试点已见结果保留，不追认独立性。',
        methods=[dict(line=line,variant=key,definition=text,primary=1,unit='month' if line=='long' else 'trading_session',
            additional=[3,6,12] if line=='long' else [5,10,20]) for line,key,text in METHODS],
        hypothesis='每种方法前20等权的下一次调仓间隔美元总回报，相对当期同池等权的跨期算术平均超额大于零。按实际更新频率定主期限。其他期限仅检验衰减。',
        clock=dict(zone='America/New_York',long='末交易日实际收盘后一秒，次月首个交易日开盘至再过N个月首个交易日开盘',
            short='观察日的下一交易日收盘后一秒，之后首个交易日开盘至第N个后续交易日开盘',
            execution='开盘是研究价格假设。验证成交需另核开盘成交量、价差、冲击、停牌与订单规模。不可成交时不替补或事后改日。'),
        cohorts=dict(development='2015–2020',comparison='2021–2023',retrospective='2024–2025',
            embargo='从信号至观察终点必须同段。跨界、终点未到或未定分别隔离。任何用过或无法证明独立的区间只供描述。旧2025未通过不覆盖。',
            forward='从独立性与封存凭据齐备后的首个完整周期起，连续24个月度或504个日度主窗口为首个固定复核点。只在全部到期后检验一次。独立样本不足保持证据不足。'),
        universe='逐日或月末按当时Nasdaq普通股资格、永久证券编号、股类和交易所沿革重建。资格异议、缺报、数据限制与无分数逐项保留，不删股缩样。GM旧市场资格D隔离。TNT禁止续接场外报价。',
        input='主检验采用A级完整依赖。B仅经真实校准和冻结后的隔离情景，C仅诊断，D隔离。2/5/10个完整交易日的延迟情景不得提前已知晚到。旧HELD_CLOCK不放行。旧值、单独较早原报、两种NATR种子分开。',
        ranking='长线三榜共用两指标均合格池，另列单项各自覆盖。短线两榜共用ROC有效池。并列取平均秩百分位，方向先于转换，百分位降序后永久编号升序。榜内取前20等权。风险NATR14不筛选。少于20列实际数，留缺口，不做20席主检验。',
        comparison='主对照为相同可评分池等权。另列完整历史合格池等权及已获许可的Nasdaq Composite总回报，缺对照明确披露。任何对照不得使用错日、异币种、不同权益或未来样本。无完整对照不对该项下结论。',
        outcome='标签隔离保存。以未复权实际价格和权益流水复原单股总回报，期间分红按除息日收盘再投资，合股拆股按有效股数处理，禁止双计。持有期间包含退出日开盘前生效权益，不含进入日开盘前生效权益。退市、清算、并购、分拆逐项核实权利、币种、换股与实际结算，现金终止后以美元现金持有至观察终点。无依据不得假定清零、补昨价或沿用新代码。',
        missing='缺失、未到期、无价、零成交、权利待核、股类或版本冲突均带原因。保持信号时分母和应有权重，不用未来有价与否筛选。缺口影响相应结论则仅报范围与诊断，不能通过。未受影响的其他用途独立推进。',
        statistics=dict(primary='每期前20算术平均总回报减同池算术平均总回报，再对各期等权平均。正超额定义为赢，零不计赢。跨期先按日期分组，不把股票或滚动窗口当作独立样本。',
            inference='固定长度循环分块自助法，按连续交易期共同抽取。每轮抽到原长度截断，主检验统计量为平均超额。按时间升序、月度3期块、日度20期块。各线各自同一抽样索引。零假设下居中后使用右尾，加一修正。',
            family=5,alpha_family=0.05,correction='Bonferroni',threshold=0.01,repetitions=19999,seed=3161201,
            secondary='同池逐期Spearman秩相关、均值与标准差之比、等人数五组收益、前20胜率及超额、分年度及前后半段、期限衰减、延迟、换手、风险和行业、上市年限、市值、退市覆盖偏差。市场状态用已许可宽基截至决策时过去12个月总回报正或非正，缺基准不填。'),
        verdict=dict(method='有独立证据且主样本满足完整性要求后，平均超额>0、胜率>50%、前后等分两段平均超额均>0、单侧p<=0.01须同时满足。否则记录未达到预设标准，不等于证明无效。缺证或无独立样本保持证据不足。',
            application='方法通过后，按信号时权重与对应基准各自实际换手计算。扣费后主期限平均超额为正且翻倍费用下仍为正，容量、可交易性及实际费用依据齐备，才支持成本后用途。禁止由研究自动生成交易。'),
        costs=dict(actual='按同一美元资金规模。单边买卖额分别乘对应日期的费用、半价差、滑点和冲击分项费率，去除重复成分，卖出税费单列。换手为漂移后权重与新目标权重差绝对值之和的一半。计入首尾建仓清仓。量、费用表、资金规模或可交易性不明时不签发成本后资格。',
            scenarios_one_way_bps=[0,5,10,25,50],scenarios='仅作单边总摩擦敏感性情景，不能代替真实成本。辅助持有期不择优换作主周期。'),
        restrictions='仅冻结研究设计。独立样本、许可、时点及输入等级、真实全池、分区标签、独立验算和运行授权另核。此程序不含开封逻辑。更改定义或阈值另立新版本，保留原判定。')


def validate(p):
    check([r['variant'] for r in p['methods']]==list(VARIANTS['long']+VARIANTS['short']),'family')
    check(all([m['primary'],*m['additional']]==([1,3,6,12] if m['line']=='long' else [1,5,10,20]) for m in p['methods']),'horizon')
    test=p['statistics']
    check(test['family']==len(p['methods']) and test['threshold']*test['family']==test['alpha_family'],'family alpha')
    check(p==protocol(),'study drift')


def run():
    guard(DEST)
    with external_output_lock(M/'V3.1标签.lock'):
        check(registry()['digest']==BINDINGS[TASKS],'tasks')
        pins={str(p):h for p,h in BINDINGS.items()}
        for p,h in BINDINGS.items():
            check(sha(p)==h,str(p))
        plan=protocol()
        validate(plan)
        name='五榜验证规则.json'
        meta=dict(script=sha(HERE),pins=pins,step='04',returns_read=False,applied=0,formal=False,
                  labels_released=0,independence_verified=False,authority_to_open=False)
        if not DEST.exists():
            with TemporaryDirectory(dir=ROOT) as tmp:
                folder=Path(tmp)
                write(folder/name,plan)
                validate(read(folder/name))
                write(folder/REPORT.name,dict(meta,files={name:sha(folder/name)},registered_utc=now()))
                guard(DEST)
                folder.rename(DEST)
        validate(read(DEST/name))
        saved=read(REPORT)
        check(saved==dict(meta,files={name:sha(DEST/name)},registered_utc=saved['registered_utc']),'frozen evidence')
    register('04','五榜预注册-r1','PARTIAL',REPORT)
    print(REPORT,sha(REPORT),saved['registered_utc'],saved['files'])


if __name__=='__main__':
    run()
