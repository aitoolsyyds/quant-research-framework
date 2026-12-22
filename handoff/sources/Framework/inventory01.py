from pathlib import Path
import receipt as r
root=Path.cwd()
osroot=(root.parents[3]/'project/05_数据与运行支撑/Investment_OS_2.0').resolve()
items=[
('launch.py','原启动器指向 8765，带外盘保护与 macOS 浏览器路径','只复用 URL 和 StudyPreview，未启动原服务'),
('serve.py','StudyPreview.do_GET 选择页路由已调用','其余管理、交易和任意文件路由拒绝'),
('apps/web/research/customer.html','原件逐字节返回','旧脚本要求五榜各满 20，不能表达未核'),
('apps/web/research/customer.js','仅核摘要，旧版五榜约束保留','隔离端以 selection_entry.js 接收状态'),
('domains/quant/ranking.py','复用平均秩 _percentiles','原 _rank 有持有优先与现金语义，不直接接入'),
('domains/quant/factors.py','复用 _wilder，check_risk.py 验缺早期价与复权','真实权限与风险时点缺失')]
local=[
('check_entry_pair.py','按两次独立回执核入口引用、版本、任务、用途和展示摘要','只验证所记录的一对本机诊断请求'),
('check_note_identity.py','真实本机接口、隔离库，核同名不同类型、旧记录、同号跨线、重启与删除','不触及用户持有数据'),
('check_note_kind.cjs','旧记录显式编辑、代码规范化、永久 ID 保留大小写及独立移除','未计指定浏览器实测'),
('check_interrupted.py','强退与超时分别核已收、明确未收、冲突或待核','独立进程，仅隔离输入'),
('check_drill_receipt.py','新旧三次演练按回执查事件明细及版本','不判真实信号'),
('check_limits.py','双线共享限额及两种 Retry-After，持久回读','主动请求额度为零'),
('check_recovery.py','跨进程验原编号接收次数、日月计划与重启','无真实开机计划任务'),
('approval_cases.py','模拟排名或风险许可在落盘期间到期与撤回，检查回滚与恢复','无真实信号授权'),
('check_history.js','核对四种历史方法、单独到期与页面清空','未计指定浏览器实测'),
('check_inventory34.py','按02盘点v2回核独立引用的117份01依据','仅绑定对应旧版'),
('check_guide.py','核对一页说明标签和链接','待用户实走'),
('attempts.py','手动请求查证，失败、重复、回执落盘后失联及重启','只返回历史状态和任务编号，未接实盘或调度'),
('check_attempts.py','本机 HTTP 故障及新进程回读','未取得信号用途'),
('check_lookup.cjs','仅查回执链接和六个状态','未计指定浏览器通过'),
('Start-Research.cmd','指定 WSL 路径，--check 已核','原生产环境仍暂停'),
('portal.py','Reader 及只读刷新，check_live02.py 验撤回和替换','待授权历史与当前信号包'),
('main_route.py','原路由 7 项摘要与受限接口，check_main_route.py 验漂移','D01 仍缺真实名单'),
('selection_entry.js','当前不可用、导航、错误反馈','不接账户或伪造旧五榜'),
('demo.py','两期虚构数据和完整评分，不涉及私人持有记录','仅交互练习'),
('continuity.py','按相邻观察日、同线规则与永久编号跟踪，核对截止和失效','真实两版序列、连续资格和持有用途待验'),
('check_display.cjs','通过本机 HTTP 将整份手动响应交页面脚本验收，含中途撤回','未计入指定浏览器实机通过'),
('check_handback.py','只核八个发布指针、清单和双向回执版本','不读取受限行情或追加用途'),
('decision_clock.py','用独立日历识别手动核对时最新计划观察日、锁定、开盘和失效','无信号，日历不足时仅显示待核'),
('index.html','按任务、批次、时间和版本回查，分列交接状态，逐项比较相邻版本','真实排名、风险与判断待验'),
('formula.py','检查 4 条定义、错误字段/单位/名额','真实复算未赋权'),
('historical_risk.py','按排名复核号和永久编号另验逐日风险，缺件分项显示未知','无真实逐股风险展示授权'),
('Check-Pair.cmd','本人主动手动核对订阅和公司行动，未接页面初始化','仅限订阅有效期本人本机'),
('pair_review.py','同版116项来源、544股日、四窗口与11事件','无实时账户核验，实际股数、连续资格和权益未证'),
('issuer_review.py','51 来源与五季原包、10 个申报及 11 项公告同版核对','仅手动 C 级观察，未证资格与权益'),
('universe.py','独立核分母、身份和排除项，防止错误空榜','仅 01 映射隔离通过，未有真实授权排名包'),
('Check-Anomalies.cmd','本人本机主动核对历史成交量异常','无自动调用'),
('anomaly_review.py','逐日成交量、股类、申报和同码场外报送','不能据此判定全市场成交量、交易资格或首收'),
('historical.py','四规则分别核双侧合同、01 用途、逐键归属与原件','无真实历史排名用途回执'),
('share_units.py','调整股数精确文本，支持科学记数','实际成交量另证'),
('audit_b04.py','两线 34963 个单元与逐日归属摘要核对','权限未发布'),
('gap_review.py','145 项依赖重读和撤下测试','只读缺件'),
('comparison.py','五法冻结 C 级报告和独立复验同次核对','未独立验效'),
('extension_review.py','20 个补充交易日，9 个计划窗口','未核实行情时段归属'),
('session_review.py','两份交易时段公告与冻结日历交叉核对','原缺 4 个时点，另验补充日历'),
('rules.py','同池百分位和持有样例，64 个资格反例','已接隔离历史评分，真实授权为空'),
('risk_window.py','Wilder 与 20 日成交股数，缺件分项未知','两线无已核风险时点'),
('holding_review.py','本机待核记录与手动核对版本匹配，写入前再次核验','不查账户，不做真实证券判断'),
('holding_store.py','区分编号类型和期限，保留原始永久编号、历史与版本','本机独立记录，无账户或账本'),
('versions.py','摘要存档，改件撤销，check_versions.py','实榜端到端重放待验'),
('personal.py','人工检查订阅和原报依赖，拒绝自动用途','仅原档运算'),
('audit_personal.py','独立 46 点复算，6 项换位与 10 项输入变动','身份仅限存档上下文'),
('current_windows.py','逐线对 11 份元数据、冻结日历和补充日历，22 个定向异常','只看收件日期，真实价格和资格未核'),
('freshness.py','核目录、日历、11 份索引和失效日期','不解析现时行情，不得回填'),
('coverage02.py','诊断原键、授权与时钟，8 项语义反例','未取得排名用途'),
('audit_risk02.py','核四个历史窗口与 32 项对照','不授予信号权限'),
('risk_receipt.py','独立风险依据核对，撤回和恢复','无首次可用证据，指标值不展示'),
('read_guard.py','提交前后核对来源与排名、风险用途时效','无权改变上游原件'),
('journal.py','锁内二次核对与撤销本次写入','旧记录保留'),
('recovery_drill.py','断网、写后退出、重启、局部撤回和恢复','仅本地有限演练'),
('isolated_update.py','旧时段重试只返回引用，复核已保存版本','未接真实调度'),
('check_bq03.py','核对 03 终局回执及 02 交接状态','无新增获准用途，实际增量未知'),
('recovery_plan.py','先保存原任务号，重启后回查；未确认结果不重发，核退避和限额','隔离接收器，不启用调度')]
text=['# A02 · 01 文件级差异及影响','', '2026-12-22。主系统目录为 '+str(osroot)+'，只读。01 隔离目录为 '+str(root)+'。','',
'|归属与文件|SHA-256|已实现或隔离已验|待接通与限制|','|---|---|---|---|']
for base,rows,owner in [(osroot,items,'主系统'),(root,local,'01')]:
    for name,done,gap in rows:
        text.append('|'+owner+' '+name+'|'+r.sha((base/name).read_bytes())+'|'+done+'|'+gap+'|')
text+=['','隔离反例见 validation-16.txt 至 validation-27.txt、validation-27b.txt、validation-ui-27.txt、validation-issuer-27.txt、validation-28b.txt、validation-holding-28.txt、validation-29b.txt、validation-ui-29.txt、validation-30b.txt、validation-ui-30.txt、validation-31.txt、validation-ui-31.txt、validation-anomaly-31.txt、validation-32.txt、validation-ui-32.txt、validation-33.txt、validation-ui-33.txt、validation-34.txt、validation-ui-34.txt、before-35.txt、validation-35.txt、validation-ui-35.txt、before-36.txt、validation-36.txt、validation-ui-36.txt、validation-recovery-36.txt、before-37.txt、validation-37.txt、validation-ui-37.txt、validation-38.txt、validation-ui-38.txt、route-browser-37d954e868fc.json 和各次接收回执。旧代码未改。原路由只在 8769 对应隔离服务实测，原 launch()、外盘生产服务与真实名单未验。','',
'剩余工作按依赖分组。历史和当期各需长短线同批用途证据，受影响项逐线重验。B05 后接 C01–C04、D01–D03，C05 逐线放行后验 D04 和 E03。E01 尚缺真实协议的限额与启动条件。无法从单次断点推算证据取得时间。']
dest=root/'A02-文件盘点-v20.md'
dest.write_text('\n'.join(text)+'\n')
assert dest.read_text().splitlines()==text
print(dest,len(items),len(local))
