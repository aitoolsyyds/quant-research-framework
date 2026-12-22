const workspacePages = {
 overview: ['总览', '查看所选场次的资金、仓位、成交和绩效。'],
 portfolio: ['组合管理', '查看账本正式记下的仓位和现金。'],
 risk: ['独立风控', '查询所选场次实际采用的风险约束。'],
 execution: ['模拟交易', '查看模拟成交与对应账本事件。'],
 performance: ['绩效复盘', '查看和持仓、成交同源的绩效报告。'],
};

const archivedHistory = '/apps/web/research-history';
const shadowActions = {
  portfolio: '运行隔离组合分析',
  risk: '运行隔离风控分析',
  execution: '运行隔离成交对照',
};
let workspaceChart;
let workspaceChartResize;

const paperStrategies = {value:'中长期价值', short_term:'短期机会', combined:'合并组合'};

function preparationPanel(key, params) {
  if (!['overview', 'execution'].includes(key) || params.get('workspace') !== 'paper'
      || ['run', 'date', 'decision_at', 'report_id', 'ledger_id'].some(field => params.has(field))) return '';
  const values = params.getAll('strategy');
  const strategy = values.length ? values[0] : 'value';
  const valid = values.length <= 1 && Object.hasOwn(paperStrategies, strategy);
  const links = Object.entries(paperStrategies).map(([scope, label]) =>
    '<a class="button' + (valid && strategy === scope ? ' primary" aria-current="page' : '')
      + '" href="?workspace=paper&amp;strategy=' + scope + '#' + key + '">' + label + '</a>').join('');
  return '<section class="card"><div class="card-head"><h2>首场模拟准备</h2>'
    + '<nav class="heading-actions" aria-label="选择准备策略">' + links + '</nav></div>'
    + (valid ? '<div id="current-paper-readiness" data-strategy="' + strategy
      + '" aria-live="polite"><p>正在核对' + paperStrategies[strategy] + '的准备状态。</p></div>'
      : '<p role="alert">请选择一种策略。</p>') + '</section>';
}

function workspacePage(key) {
  const [title, description] = workspacePages[key];
  const preferences = new URLSearchParams(location.search);
  const archiveOnly = preferences.get('workspace') === 'archive';
  const paper = preferences.get('workspace') === 'paper';
  const viewUrl = '/apps/web/' + (archiveOnly || paper ? '' : '?workspace=archive') + '#' + key;
  const actions = '<a class="button" href="' + archivedHistory + '">历史研究绩效</a>'
    + '<a class="button" href="' + escapeHTML(viewUrl) + '">'
    + (archiveOnly ? '恢复同源工作台' : paper ? '返回历史回放' : '切换到原历史视图') + '</a>'
    + '<a class="button" href="/apps/web/?workspace=paper#' + key + '">'
    + (paper ? '查看可用模拟场次' : '查看当日模拟') + '</a>';
  const overview = key === 'overview';
  const drafts = overview ? '<section class="card"><div class="card-head"><h2>本地研究草案</h2>'
    + '<a class="text-link" href="#research">全部研究</a></div>'
    + (savedTasks.length ? '<div class="table-wrap"><table><thead><tr><th scope="col">研究主题</th>'
      + '<th scope="col">阶段</th><th scope="col">操作</th></tr></thead><tbody>'
      + taskRows(savedTasks.slice(0, 3)) + '</tbody></table></div>' : '<p class="empty">暂无研究草案。</p>')
    + '</section>' : '';
  return heading('INVESTMENT OS', title, description,
    actions + (overview ? '<button class="button" data-action="export">导出草案</button>' + taskButton : '')
      + (key === 'performance' ? toolsLink('performance', '复盘与对账') : '')
      + (key === 'execution' || key === 'performance'
        ? '<a class="button" href="/apps/web/iex-technical-trial">AAPL 一股技术联调</a>' : '')
      + (shadowActions[key] ? toolsLink(key, shadowActions[key]) : ''))
    + preparationPanel(key, preferences)
    + (archiveOnly
      ? '<section class="card"><h2>原历史视图</h2><a href="' + archivedHistory + '">打开原历史研究绩效</a></section>'
      : '<section class="card" id="workspace-snapshot" aria-live="polite"><p class="empty">正在读取原账本与报告。</p></section>')
    + drafts;
}

async function loadCurrentPaper(root) {
  if (!root) return;
  const scope = root.dataset.strategy;
  if (!Object.hasOwn(paperStrategies, scope)) return;
  const current = () => root.isConnected && root.dataset.strategy === scope;
  try {
    const response = await fetch('/api/user-config/paper-readiness?strategy=' + scope, {cache:'no-store'});
    if (!current()) return;
    if (!response.ok) {
      root.textContent = response.status === 403 ? '没有权限查看该策略。' : '准备状态暂时无法核验，请稍后重试。';
      return;
    }
    const status = await response.json();
    if (!current()) return;
    if (status.mode !== 'current_paper_readiness' || status.strategy !== scope
        || !Array.isArray(status.runs) || status.approved_run_count !== status.runs.length
        || status.status !== (status.runs.length ? 'registered_runs' : 'no_approved_run')
        || status.cash_only_approval_count !== status.runs.filter(r => r.approval_purpose === 'cash_opening_only').length
        || status.opening_execution_approval_count !== status.runs.filter(r => r.approval_purpose === 'opening_execution' && r.session != null).length) {
      throw new Error('Readiness unavailable');
    }
    const stages = {
      draft_missing:'首场资金草案未保存', draft_unavailable:'资金草案暂时无法核验', draft_policy_changed:'配置已更改，草案须更新',
      missing_effective_usd:'缺少生效美元配置', available:'尚未安排首次决策',
      scheduled_pending_run_approval:'已保存，待运行批准', decision_expired:'首次决策时点已过',
      window_expired:'原开盘窗口已过', window_unavailable:'暂时无法确定开盘时段', opening_admitted:'首跑资金已入账',
    };
    const sources = {
      not_verified:'尚未核验', authorized_for_window:'所选场次的用途许可已核实', not_applicable:'此项审批不涉及开盘行情',
      awaiting_preopen_target:'等待开盘前的选股目标', preopen_target_missing:'开盘前未登记选股目标',
      awaiting_open:'选股目标已登记，等待开盘', market_input_deadline_passed:'价量收件截止时仍未核实',
      awaiting_registered_input:'等待原始开盘价和可成交股数', verified:'已核实原始开盘价和可成交股数',
    };
    const purposes = {cash_opening_only:'仅期初资金', opening_execution:'开盘模拟'};
    const rows = status.runs.map(run => [purposes[run.approval_purpose] ?? '未核审批范围', run.session, run.open_at_utc, run.policy_id,
      sources[run.open_source], sources[run.market_receipt]]);
    const funding = status.funding;
    const preview = status.planning_window;
    const planned = !status.runs.length && !status.first_decision_at_utc && preview?.status === 'calendar_preview_only'
      ? '<p class="muted">常规交易时段预览 · 尚未排场</p>'
        + workspacePairs([['期初结算参考日', preview.baseline_session],
          ['候选开盘（纽约）', preview.first_open_at_new_york],
          ['候选开盘（墨尔本）', preview.first_open_at_melbourne]])
      : '';
    root.innerHTML = '<p><a class="text-link" href="/apps/web/user-config?strategy=' + scope + '">'
      + paperStrategies[scope] + ' · 资金与风险配置</a></p>'
      + workspacePairs([['核对时间（UTC）', status.checked_at],
        ['生效资金配置', funding ? funding.budget + ' ' + funding.currency + ' · 单股上限 ' + funding.max_position_pct + '%' : '未生效'],
        ['首次决策', stages[status.first_decision_status] ?? '尚未核验'],
        ...(status.first_decision_at_utc ? [['首次决策时间（UTC）', status.first_decision_at_utc]] : []),
        ['仅期初资金获准', status.cash_only_approval_count],
        ['获准开盘模拟', status.opening_execution_approval_count]])
      + planned
      + workspaceTable(['审批范围', '场次', '开盘（UTC）', '运行绑定配置', '数据许可', '开盘价量'], rows,
        '当前没有获准场次。开盘数据许可、原始开盘价和可成交股数等待核验。');
  } catch {
    if (current()) root.textContent = '当前准备状态暂时无法核验。';
  }
}

function workspacePairs(pairs) {
  return '<dl class="history-details">' + pairs.map(([label, value]) =>
    '<div><dt>' + escapeHTML(label) + '</dt><dd>' + escapeHTML(value ?? '来源未记录') + '</dd></div>'
  ).join('') + '</dl>';
}

function workspaceTable(columns, rows, empty) {
  if (!rows.length) return '<p class="empty">' + escapeHTML(empty) + '</p>';
  return '<div class="table-wrap"><table><thead><tr>' + columns.map(column =>
    '<th scope="col">' + escapeHTML(column) + '</th>'
  ).join('') + '</tr></thead><tbody>' + rows.map(row =>
    '<tr>' + row.map(value => '<td>' + escapeHTML(value ?? '来源未记录') + '</td>').join('') + '</tr>'
  ).join('') + '</tbody></table></div>';
}

function workspaceBody(key, snapshot) {
  const {portfolio, risk, execution, performance} = snapshot;
  const paper = snapshot.mode === 'current_paper';
  const money = value => value + ' ' + snapshot.currency;
  if (key === 'overview') {
    return workspacePairs([['期末净值', money(portfolio.nav)], ['期末现金', money(portfolio.cash)],
      ['期末持有证券', portfolio.holdings.length], ['模拟成交数', execution.fills.length],
      ['累计费用', money(performance.fees)], ['净收益率', performance.net_return_pct + '%']])
      + '<div class="workspace-nav-chart" aria-label="所选场次净值曲线"></div>'
      + '<p><a class="button" href="#portfolio">查看持仓</a> <a class="button" href="#risk">查看风控</a>'
      + ' <a class="button" href="#execution">查看成交</a> <a class="button" href="#performance">查看绩效</a></p>';
  }
  if (key === 'portfolio') {
    return workspacePairs([['期末现金', money(portfolio.cash)], ['期末净值', money(portfolio.nav)]])
      + workspaceTable(['证券 ID', '账本股数', '估值价格'],
        portfolio.holdings.map(row => [row.security_id, row.quantity, row.mark]),
        '该账本截面期末没有持仓。');
  }
  if (key === 'risk') {
    const limits = risk.limits;
    return workspacePairs([['配置版本', snapshot.config_id], ['单股持仓上限（%）', limits.max_position_pct],
      ['历史最高持仓占比（%）', risk.peak_position_pct], ['持仓数量上限', limits.max_positions],
      ['单笔数量上限', limits.max_order_qty], ['总敞口上限（%）', limits.max_gross_exposure_pct],
      ['回撤上限（%）', limits.max_drawdown_pct]])
      + (risk.decisions
        ? workspacePairs([['03 风控结果', '整笔拒收'], ['原因代码', risk.decisions.reason],
          ['风控回执 SHA-256', risk.decisions.receipt_sha256]])
        : '<p class="muted">该截面未附逐笔风控判定。</p>');
  }
  if (key === 'execution') {
    const orders = execution.order_states;
    const states = {filled:'全部成交', partially_filled_cancelled:'部分成交，撤销余量', cancelled:'未成交，已撤销'};
    return workspaceTable(['事件', '成交时间', '证券 ID', '方向', '数量', '金额', '费用'],
      execution.fills.map(fill => [fill.event_seq, fill.event_at, fill.security_id,
        ({buy:'买入', sell:'卖出'})[fill.side] ?? fill.side, fill.quantity, money(fill.notional), money(fill.fee)]),
      '该账本截面没有成交。')
      + (orders ? workspaceTable(['证券 ID', '委托状态', '请求股数', '成交股数', '撤销余量'],
        orders.map(order => [order.security_id, states[order.state] ?? order.state, order.requested_quantity,
          order.filled_quantity, order.cancelled_quantity]), '该截面没有订单回执。')
        : '<p class="muted">' + (paper ? '该截面未附订单状态回执。' : '该历史截面未附实时订单状态。') + '</p>');
  }
  return workspacePairs([['期初净值', money(performance.opening_nav)], ['期末净值', money(performance.closing_nav)],
    ['净收益率', performance.net_return_pct + '%'], ['最大回撤', performance.max_drawdown_pct + '%'],
    ['累计费用', money(performance.fees)]]);
}

function workspaceNavOption(snapshot) {
  const valuations = snapshot.performance.valuations;
  if (!Array.isArray(valuations) || !valuations.length
    || valuations.some(row => typeof row.at !== 'string' || row.nav == null || !Number.isFinite(Number(row.nav)))) {
    return null;
  }
  return {
    animation: false,
    tooltip: {trigger:'axis', renderMode:'richText'},
    grid: {left:80, right:24, top:24, bottom:40},
    xAxis: {type:'category', data:valuations.map(row => row.at.slice(0,10))},
    yAxis: {type:'value', scale:true, name:snapshot.currency},
    series: [{name:'期末净值', type:'line', data:valuations.map(row => Number(row.nav))}],
  };
}

function disposeWorkspaceChart() {
  workspaceChartResize?.disconnect();
  workspaceChart?.dispose();
  workspaceChartResize = workspaceChart = undefined;
}

function drawWorkspaceChart(node, snapshot) {
  if (!node) return;
  const option = workspaceNavOption(snapshot);
  if (!window.echarts || !option) {
    node.hidden = true;
    return;
  }
  try {
    workspaceChart = window.echarts.init(node);
    workspaceChart.setOption(option);
    if (window.ResizeObserver) {
      workspaceChartResize = new ResizeObserver(() => workspaceChart?.resize());
      workspaceChartResize.observe(node);
    }
  } catch {
    disposeWorkspaceChart();
    node.hidden = true;
  }
}

async function getWorkspace() {
  const query = new URLSearchParams(location.search);
  const paper = query.get('workspace') === 'paper';
  const request = new URLSearchParams();
  if (paper) request.set('mode', 'current_paper');
  for (const key of ['run', 'date', 'decision_at', 'ledger_id', 'report_id']) {
    if (query.getAll(key).length > 1) throw new Error('Ambiguous selection');
    if ((paper || !['run','date'].includes(key)) && query.has(key)) request.set(key, query.get(key));
  }
  const path = '/api/workspace-snapshot' + (request.size ? '?' + request : '');
  const response = await fetch(path, {cache:'no-store'});
  if (!response.ok) throw new Error('Snapshot unavailable');
  const snapshot = await response.json();
  if (paper && snapshot.mode === 'current_paper' && Array.isArray(snapshot.choices)) {
    if (request.size !== 1 || (snapshot.choices.length ? snapshot.status !== 'runs_available'
        : !['no_approved_run', 'approved_awaiting_first_close'].includes(snapshot.status))) {
      throw new Error('Unexpected session list');
    }
    return snapshot;
  }
  const detailPrefix = archivedHistory + (paper ? '#close-reports?' : '?');
  if (snapshot.schema !== 'portal.workspace.v1' || snapshot.mode !== (paper ? 'current_paper' : 'historical_replay')
      || snapshot.status !== 'available' || typeof snapshot.detail_path !== 'string'
      || !snapshot.detail_path.startsWith(detailPrefix)) throw new Error('Unexpected snapshot');
  for (const key of ['ledger_id', 'report_id']) {
    if (!snapshot[key] || (request.has(key) && request.get(key) !== snapshot[key])) throw new Error('Version mismatch');
  }
  if (paper) {
    const selection = snapshot.selection;
    if (!selection || selection.run !== snapshot.run_id || selection.ledger_id !== snapshot.ledger_id
        || selection.report_id !== snapshot.report_id || ['run', 'date', 'decision_at'].some(key =>
          !request.get(key) || request.get(key) !== selection[key])) throw new Error('Session mismatch');
  }
  return snapshot;
}

async function loadWorkspace(key, root) {
  loadCurrentPaper(document.querySelector('#current-paper-readiness'));
  if (!root) return;
  try {
    const s = await getWorkspace();
    if (!root.isConnected) return;
    if (s.choices) {
      root.innerHTML = '<h2>全部策略的已存模拟场次</h2>'
        + (s.choices.length ? s.choices.map(choice => {
          const query = new URLSearchParams({workspace:'paper', run:choice.run_id, date:choice.date,
            decision_at:choice.decision_at, ledger_id:choice.ledger_id, report_id:choice.report_id});
          return '<p><a class="button" href="/apps/web/?' + escapeHTML(query) + '#' + key + '">'
            + escapeHTML(choice.date + ' · ' + choice.strategy) + '</a></p>';
        }).join('') : '<p class="empty">' + (s.status === 'no_approved_run'
          ? '当前没有获批的模拟场次。' : '已有获批场次，尚无可查看的日终报告。') + '</p>');
      return;
    }
    const paper = s.mode === 'current_paper';
    const pinned = paper ? new URLSearchParams({workspace:'paper', ...s.selection})
      : new URLSearchParams({workspace:'archive', decision_at:s.published_at, ledger_id:s.ledger_id, report_id:s.report_id});
    if (location.search !== '?' + pinned) history.replaceState(history.state, '', '?' + pinned + '#' + key);
    const replayLink = !paper && key === 'performance'
      ? ' <a class="button" href="/apps/web/research-tools?section=performance&amp;as_of='
        + encodeURIComponent(s.published_at) + '">用 QuantStats 复算本场绩效</a>'
      : '';
    root.innerHTML = '<div class="card-head"><div><h2>' + escapeHTML(s.label) + '</h2>'
      + '<p>' + (paper ? '获准当日纸面模拟 · 日终' : '历史回放') + ' · 账本事件 ' + escapeHTML(s.event_upper_seq) + '</p></div>'
      + '<div><a class="button" href="' + escapeHTML(s.detail_path) + '">打开该场次原报告</a>'
      + replayLink + '</div></div>'
      + workspaceBody(key, s)
      + '<details><summary>账本与估值时间</summary>'
      + workspacePairs([['运行', s.source_run_id], ['账本', s.ledger_id], ['报告', s.report_id],
        ['纽约', s.valuation_at_new_york], ['墨尔本', s.valuation_at_melbourne]]) + '</details>';
    if (key === 'overview') drawWorkspaceChart(root.querySelector('.workspace-nav-chart'), s);
  } catch {
    if (!root.isConnected) return;
    const paper = new URLSearchParams(location.search).get('workspace') === 'paper';
    root.innerHTML = '<p class="empty">' + (paper ? '该模拟场次或报告版本暂不可用。' : '暂时无法读取已核验快照。') + '</p>'
      + (paper ? '<a class="button" href="/apps/web/?workspace=paper#' + key + '">查看可用模拟场次</a>'
        : '<a class="button" href="' + archivedHistory + '">打开历史研究绩效</a>');
  }
}

// A review URL pins one published window. Requests never imply a new run.
const runLinks = {
  overview: [['投资配置','user-config'],['本次研究','#research'],['历史研究复盘','research-history']],
  personal: [['管理配置','user-config']],
  opportunities: [['本次个股研究','#research']],
  research: [['本次投资机会','#opportunities'],['本次宏观与行业','#macro'],['研究工具','research-tools?section=research']],
  macro: [['本次个股研究','#research'],['研究工具','research-tools?section=research']],
  factors: [['本次数据快照','#data'],['本次实验','#quant'],['因子与模型','research-tools?section=quant']],
  data: [['本次因子','#factors'],['相关任务','#infrastructure']],
  infrastructure: [['本次数据快照','#data']],
  evolution: [['查看对照实验','#quant']],
  quant: [['独立验证与改进','#evolution'],['研究工具','research-tools?section=quant'],['成本复核','research-tools?section=cost']],
  performance: [['历史复盘','research-history'],['复盘工具','research-tools?section=performance']],
  execution: [['模拟准备与已存场次','?workspace=paper#execution']],
  holdings: [['历史持仓回看','?workspace=archive#portfolio']]
};
const runLabels = {
  record_id:'记录编号', source_ref:'来源', available_at:'可见时间', evidence_ids:'证据编号',
  instrument_id:'证券编号', symbol:'证券代码', status:'状态', reason:'原因', label:'名称',
  card_id:'研究卡编号', version:'采用版本', policy_version:'政策版本', rule_version:'规则版本',
  origin_strategy_id:'来源策略', route:'采用方式', path:'研究方向', horizon:'研究期限',
  first_visible_at:'首次可见时间', decision_at:'判断形成时间', research_received_at:'研究接收时间',
  counter_evidence:'反证编号', invalidation_rule:'失效条件', score_sha256:'评分摘要',
  receipt_id:'研究回执编号', buy_price_cap:'当时价格上限', price_condition:'当时价格条件',
  nav:'净资产', cash:'现金', fees:'费用', net_return_pct:'净收益率（%）', holdings_count:'持仓数',
  fills_count:'成交笔数', budget:'预算', currency:'币种', risk_preference:'风险偏好',
  max_order_qty:'单笔数量上限', max_positions:'持仓数上限', max_drawdown_pct:'最大回撤（%）',
  max_position_pct:'单股上限（%）', max_gross_exposure_pct:'总敞口上限（%）',
  limit_action:'超限时', drawdown_action:'达到回撤上限时', policy_sha256:'采用规则摘要',
  effective_at:'生效时间', expires_at:'失效时间', decision:'判断', action:'操作', qty:'数量',
  price:'价格', target_qty:'目标数量', weight:'权重', score:'评分', coverage:'覆盖范围',
  order_id:'委托编号', fill_id:'成交编号', event_seq:'事件序号', quantity:'数量', mark:'估值',
  decision_run_id:'原决策批次', target_id:'目标编号', decision_sha256:'风控回执摘要',
  strategy_target_sha256:'合并前的策略目标编号', strategy_receipt_sha256:'策略目标接收回执摘要',
  order_report_sha256:'委托前报告摘要', judgment_sha256:'研究判断摘要',
  order_sha256:'委托摘要', source_sha256:'来源摘要', event_ledger_id:'账本编号',
  settled_cash:'已结算现金', frozen_cash:'冻结现金', available_cash:'可用现金', cost:'持仓成本',
  valid_until:'有效截止时间', receipt_sha256:'回执摘要', nav_cents:'净资产（美分）',
  fees_cents:'费用（美分）', start_at:'统计起点', end_at:'统计截止',
  event_at:'事件时间', side:'方向', fee:'费用', notional:'成交金额',
  opening_nav:'期初净资产', closing_nav:'期末净资产', missing_reason:'缺失原因',
  adoption:'采用情况', issue:'问题', dependency:'依赖', task_id:'任务编号', hypothesis:'假设',
  result:'结果', factor_id:'因子编号', sector:'行业', event:'事件', impact:'影响',
  industry:'行业', context_id:'背景资料编号', context_kind:'资料类别', as_of:'研究截止时间',
  context_sha256:'背景资料摘要', result_sha256:'复核结果摘要', card_sha256:'研究卡摘要',
  document_id:'原件编号', revision_id:'原件版本', locator:'原文位置', evidence_ref:'资料条目',
  received_at:'接收时间', read_at:'读取时间', published_at_source:'原件发布时间',
  question:'研究问题', scope_detail:'适用范围', mechanism:'假设路径', confounders:'其他解释',
  unknowns:'待核事项', item_type:'记录类别', finding:'原文要点', metric:'指标',
  period:'统计期间', value:'数值', unit:'单位', source_currency:'原币种', role:'产业链角色',
  batch_id:'评分批次', used_by:'使用策略', data_version:'数据版本', program_version:'程序版本',
  withdrawn_at:'撤回时间', definition_sha256:'定义摘要', frequency:'频率', direction:'方向',
  window:'窗口长度', effectiveness:'有效性检验', verification:'复核情况', component_id:'组件编号',
  definition:'定义或公式版本', snapshot_id:'输入快照', inputs_known_at:'输入可见时间',
  pool_sha256:'候选池摘要', calendar_sha256:'交易日历摘要', universe_version:'股票池版本', purpose:'数据用途',
  experiment_id:'实验编号', baseline:'对照版本', candidate:'候选版本', sample:'独立样本', parameters:'参数或评分规则',
  evidence_kind:'资料性质', comparison_sha256:'对照摘要', validation_sha256:'验证摘要',
  benchmark_ref:'基准编号', disputed_count:'争议案例数', baseline_correct:'对照正确数', candidate_correct:'候选正确数',
  known_count:'有明确答案的案例数', correct_delta:'正确数变化', holdout_period:'独立样本区间',
  net_bps:'净收益变化（基点）', fee_cents:'费用（美分）', risk_bps:'风险（基点）', selection_bps:'选股表现变化（基点）',
  exit_code:'退出码', artifact_ref:'产物清单摘要', artifact_count:'产物数', tool:'工具或模块'
};
const runStatuses = {available:'有可查记录', empty:'没有符合条件的记录', expired:'记录已过期',
  partial:'部分信息待核实', gap:'缺少该板块的来源'};
const runErrors = {400:'查询条件无效，请重新选择。',403:'当前没有读取或导出权限。',
  404:'未找到该运行，或尚未到可见时间。',409:'版本核对失败，请重新选择运行。',
  503:'外接硬盘或数据服务暂不可用，请检查连接后重试。'};

function runReason(reason) {
  const evidence = {
    CATALOG_NOT_ATTACHED:'本次未附完整因子目录。', FACTOR_RECHECK_PENDING:'复算与有效性检验仍待核实。',
    SCORE_LATER_WITHDRAWN:'该批次后来已撤回，仅保留当时记录。', SCORE_MISSING:'部分证券没有评分。',
    DATA_RELEASE_UNVERIFIED:'仅显示当次输入。正式用途仍需发布凭证。',
    EXPERIMENT_GAPS:'两组记录不完整或条件不同，不能直接比较。', VALIDATION_GAPS:'独立验证仍有缺口。',
    ADOPTION_UNVERIFIED:'本页不代表已批准采用。'
  };
  if (Object.hasOwn(evidence, reason)) return evidence[reason];
  if (reason.startsWith('MISSING_')) {
    const label = runLabels[reason.slice(8).toLowerCase()];
    if (label) return '缺少' + label;
  }
  if (reason === 'SOURCE_NOT_PROVIDED') return '该次运行没有提供这个板块的资料。';
  if (reason === 'MACRO_MISSING') return '本次缺少可核实的宏观资料。';
  if (reason === 'INDUSTRY_MISSING') return '本次缺少可核实的行业资料。';
  if (reason === 'MACRO_LIMITED') return '宏观资料或传导依据不完整。';
  if (reason === 'INDUSTRY_LIMITED') return '行业指标或影响依据不完整。';
  if (reason === 'ORDER_DECISION_NOT_VERIFIED') return '未核实原始决策，暂不显示目标编号。';
  return reason;
}

function researchWatch(view) {
  if (view.page !== 'factors' || !view.watch) return '';
  const tag = view.binding.scope === 'synthetic_only' ? '隔离样例' : '仅作研究观察';
  const headings = {long:'长线月末', short:'短线每日'};
  const sections = Object.entries(headings).map(([key, heading]) => {
    const line = view.watch[key];
    if (line.status !== 'research_only') {
      return '<p><b>' + heading + '</b>　' + (line.status === 'missing'
        ? '本次运行未登记观察榜。' : '观察榜来源缺失或校验未通过，已隐藏名单。') + '</p>';
    }
    const reasons = Object.entries(line.gaps || {});
    const missing = reasons.reduce((sum, [, count]) => sum + count, 0);
    const gaps = missing ? '<p>未评分 ' + missing + ' 只（'
      + reasons.map(([label, count]) => escapeHTML(label) + ' ' + escapeHTML(count) + ' 只').join('，')
      + '）。</p>' : '';
    const boards = line.boards.map(board => {
      const rows = board.rows.map(r => '<tr>' + [r.rank, r.ticker, r.security_id, r.score,
        r.reason, r.risk.natr14 ?? '缺失'].map(v => '<td>' + escapeHTML(v) + '</td>').join('') + '</tr>').join('');
      const count = board.coverage;
      return '<details class="run-record"><summary>' + escapeHTML(board.title) + '　已评分 '
        + escapeHTML(count.scored) + ' / ' + escapeHTML(count.eligible) + '　展示 ' + board.rows.length + ' 只</summary>'
        + (board.status === 'insufficient' ? '<p>资料不足，暂无名单。</p>'
          : '<div class="table-wrap"><table><thead><tr><th>名次</th><th>代码</th><th>证券 ID</th>'
          + '<th>百分位分</th><th>理由</th><th>风险 NATR14</th></tr></thead><tbody>'
          + rows + '</tbody></table></div>') + '</details>';
    }).join('');
    return '<h3>' + heading + '</h3><p>截至 ' + escapeHTML(line.as_of) + '　来源版本 '
      + escapeHTML(line.source_version) + '</p>' + gaps + boards;
  }).join('');
  return '<section><h2>研究观察榜</h2><p>' + tag
    + '。每榜最多展示 20 只。方法尚未验证，不能用于下单。NATR14 只提示风险。</p>' + sections + '</section>';
}

function runRows(view) {
  const b = view.binding;
  const status = runStatuses[view.status];
  if (!status || !Array.isArray(view.gaps)) throw new Error('无效状态');
  const facts = [['运行', b.run_id], ['账户',b.account_id], ['范围',b.scope], ['模式',b.mode],
    ['估值时点', b.valuation_at_utc], ['最后核验', view.last_verified_at || '尚未核验']];
  const changes = view.corrections.map(c => '有更正 · ' + escapeHTML(c.report_id)
    + ' · 事件截止 ' + c.event_upper_seq).join('<br>');
  const rows = (view.items || []).map(row => {
    let label = row.label || row.symbol || row.instrument_id || row.record_id;
    if (view.page === 'execution' && row.fill_id) {
      const origin = !row.decision_run_id ? '原决策待核'
        : row.decision_run_id === b.source_run_id ? '本期委托' : '期初挂单';
      const side = row.side === 'BUY' ? '买入' : row.side === 'SELL' ? '卖出' : '';
      const strategy = row.origin_strategy_id ? '策略 ' + row.origin_strategy_id : '';
      label = [label, origin, strategy, side && row.quantity ? side + ' ' + row.quantity + ' 股' : side,
        '成交 ' + row.fill_id].filter(Boolean).join(' · ');
    }
    const actions = {block_new:'拒绝新增风险', pause_and_review:'暂停新增风险并复核'};
    const routes = {quant:'量化', research:'研究', joint:'研究与量化'};
    const results = {comparable:'可比较',not_comparable:'不可比较',continue_testing:'继续验证',
      reject:'不建议采用',retain_for_review:'保留待审'};
    const title = k => k === 'target_id' && view.page === 'execution' ? '合并后的账户目标编号' : runLabels[k] || k;
    const lines = Object.entries(row).map(([k,v]) => '<dt>' + escapeHTML(title(k))
      + '</dt><dd>' + escapeHTML(v == null ? '未提供' : k === 'missing_reason' ? runReason(v)
        : k === 'route' ? routes[v] || v
        : k === 'result' && Object.hasOwn(results,v) ? results[v]
        : k === 'limit_action' || k === 'drawdown_action' ? actions[v] || v
        : Array.isArray(v) ? v.join('、') : v) + '</dd>').join('');
    return '<details class="run-record"><summary>' + escapeHTML(label) + '</summary><dl>' + lines + '</dl></details>';
  }).join('');
  const gaps = view.gaps.map(reason => escapeHTML(runReason(reason))).join(' · ');
  let sync = '';
  if (view.page === 'infrastructure') {
    const states = {paused:'暂停', pending_sync:'待同步', synced:'已核对同步记录'};
    sync = '<p>ClickUp · ' + (view.clickup ? states[view.clickup.status] : '暂缓')
      + (view.clickup ? ' <a class="text-link" href="' + escapeHTML(view.clickup.task_url)
        + '" rel="noreferrer">项目进度</a>' : '') + '</p>';
  }
  return '<div class="run-status"><strong>' + status + '</strong><span>' + (view.items || []).length
    + ' 条</span></div>' + (gaps ? '<p>' + gaps + '</p>' : '')
    + '<dl>' + facts.map(([k,v]) => '<dt>' + k + '</dt><dd>' + escapeHTML(v) + '</dd>').join('') + '</dl>'
    + (changes ? '<p>' + changes + '。当前仍显示所选原版。</p>' : '') + sync + researchWatch(view)
    + '<details class="run-record"><summary>核对版本与来源</summary><dl>'
    + [['配置',b.config_id],['报告',b.report_id],['账本',b.ledger_id],['事件截止序号', b.event_upper_seq],
       ['来源',b.source_ref],['快照摘要',view.snapshot_sha256]].map(([k,v]) =>
       '<dt>' + k + '</dt><dd>' + escapeHTML(v) + '</dd>').join('') + '</dl></details>' + rows;
}

async function requestRun(query, signal) {
  const response = await fetch('/api/workspace?' + query, {cache:'no-store', signal});
  const result = await response.json();
  if (!response.ok) {
    const msg = runErrors[response.status] || '读取失败，请重试。';
    const error = new Error(msg + (result.last_verified_at ? ' 最后核验 ' + result.last_verified_at : ''));
    error.exportDenied = response.status === 403 && result.error === 'EXPORT_FORBIDDEN';
    throw error;
  }
  if (result.binding.run_id !== query.get('run_id') || result.binding.account_id !== query.get('account_id')
      || !/^[a-f0-9]{64}$/.test(result.snapshot_sha256) || !result.read_only
      || result.page !== query.get('page') || (query.has('snapshot_sha256')
        && result.snapshot_sha256 !== query.get('snapshot_sha256'))) throw new Error(runErrors[409]);
  return result;
}

function renderRun(page, title, description, params, showRecords = () => {}) {
  const searchFields = {
    factors:['factor_id','component_id','batch_id','instrument_id'], data:['snapshot_id','factor_id','batch_id'],
    quant:['experiment_id','origin_strategy_id'], evolution:['experiment_id','origin_strategy_id'],
    infrastructure:['task_id','tool'], macro:['card_id','industry','instrument_id'],
    opportunities:['instrument_id','card_id'], research:['instrument_id','card_id']
  };
  const selector = searchFields[page] ? '<select name="field" aria-label="筛选字段">'
    + ['record_id', ...searchFields[page]].map(k => '<option value="' + k + '">' + runLabels[k] + '</option>').join('')
    + '</select>' : '记录编号';
  const links = (runLinks[page] || []).map(([text, href]) =>
    '<a class="button" href="' + (href.startsWith('#') ? href : '/apps/web/' + href) + '">' + text + '</a>').join('');
  const escapeParam = key => escapeHTML(params.get(key) || '');
  $('#content').innerHTML = heading('INVESTMENT OS', title, description, links)
    + '<section class="card run-sheet"><form class="run-select" id="run-select" autocomplete="off">'
    + '<label>运行编号<input required name="run_id" value="' + escapeParam('run_id') + '"></label>'
    + '<label>账户编号<input required name="account_id" value="' + escapeParam('account_id') + '"></label>'
    + '<button class="button primary">读取记录</button></form>'
    + '<div id="run-result" role="status"><p>输入两个编号后读取。切换板块时保留同一版本。</p></div>'
    + '<form class="run-select" id="run-filter" hidden><label>按' + selector + '筛选<input name="record_id"></label>'
    + '<button class="button">筛选或刷新</button><button class="button" value="compare">核对导出版本</button><button class="button" value="export">导出所见记录</button></form>'
    + (page === 'factors' ? '<p>导出仅含因子记录，不含研究观察榜。</p>' : '')
    + '<p id="run-message" role="alert"></p></section>';
  const form = $('#run-select'), filters = $('#run-filter'), root = $('#run-result'), note = $('#run-message');
  let active, visible;
  function reset() {
    active?.abort();
    visible = null;
    showRecords([]);
    filters.hidden = true;
    root.replaceChildren();
    note.textContent = '';
  }
  async function load(query, exporting = false, notice = '') {
    active?.abort();
    active = new AbortController();
    const {signal} = active;
    const current = () => root.isConnected && !signal.aborted;
    note.textContent = exporting ? '正在核对导出版本…' : '正在读取记录…';
    if (!exporting) { showRecords([]); root.replaceChildren(); filters.hidden = true; visible = null; }
    try {
      const view = await requestRun(query, signal);
      if (!current()) return;
      if (exporting) {
        if (!visible || Object.hasOwn(view, 'watch') || JSON.stringify(view) !== visible.body) throw new Error(runErrors[409]);
        if (exporting === 'compare') {
          note.textContent = '导出与页面一致 · ' + view.snapshot_sha256.slice(0,12)
            + ' · ' + view.items.length + ' 条。仅核对，未下载。';
          return;
        }
        const uri = URL.createObjectURL(new Blob([JSON.stringify(view,null,2)], {type:'application/json'}));
        const a = document.createElement('a');
        a.download = page + '-' + view.snapshot_sha256.slice(0,12) + '.json';
        a.href = uri; a.click(); setTimeout(() => URL.revokeObjectURL(uri), 1000);
        if (visible.hasWatch) return load(visible.query);
      } else {
        query.set('snapshot_sha256',view.snapshot_sha256);
        const url = new URLSearchParams(query);
        url.delete('page'); url.delete('record_id'); url.delete('filters');
        history.replaceState(history.state, '', '?' + url + '#' + page);
        root.innerHTML = runRows(view);
        showRecords(view.items || []);
        // The watch is a read-only supplement, never part of an export.
        const {watch, ...records} = view;
        visible = {query, body:JSON.stringify(records), hasWatch:!!watch};
        filters.hidden = false;
      }
      note.textContent = notice;
    } catch (error) {
      if (!current()) return;
      if (exporting && error.exportDenied && visible) {
        return load(visible.query, false, '没有导出权限。已重新核对阅读权限。');
      }
      reset();
      note.textContent = Object.values(runErrors).some(msg => error.message.startsWith(msg))
        ? error.message : '暂时无法核对记录，请重试。';
    }
  }
  form.oninput = () => {
    reset();
    history.replaceState(history.state, '', location.pathname + '#' + page);
  };
  form.onsubmit = event => {
    event.preventDefault();
    reset();
    filters.reset();
    const query = new URLSearchParams(new FormData(form));
    query.set('page',page);
    load(query);
  };
  filters.onsubmit = event => {
    event.preventDefault();
    if (!visible) return;
    const query = new URLSearchParams(visible.query);
    const exporting = event.submitter?.value === 'compare' ? 'compare' : event.submitter?.value === 'export';
    if (exporting) query.set('export','1');
    else {
      query.delete('filters');
      query.delete('record_id');
      const value = filters.elements.record_id.value.trim();
      const field = filters.elements.field?.value || 'record_id';
      if (value && field === 'record_id') query.set('record_id',value);
      else if (value && searchFields[page]?.includes(field)) query.set('filters',JSON.stringify({[field]:value}));
    }
    load(query,exporting);
  };
  if (params.has('run_id') && params.has('account_id')) {
    const query = new URLSearchParams({run_id:params.get('run_id'),account_id:params.get('account_id'),page});
    if (params.has('snapshot_sha256')) query.set('snapshot_sha256',params.get('snapshot_sha256'));
    if (['account_id','run_id','snapshot_sha256'].some(field => params.getAll(field).length > 1)) {
      root.textContent = runErrors[400];
      return;
    }
    load(query);
  }
}
