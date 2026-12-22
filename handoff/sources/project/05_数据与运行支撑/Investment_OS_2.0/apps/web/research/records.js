;(() => {
  'use strict';
  const sections = window.PortalSections ??= {};
  const labels = {
    record_id:'记录编号', source_ref:'来源', source_sha256:'来源摘要', evidence_ref:'证据引用',
    evidence_ids:'证据编号', available_at:'可见时间', valid_until:'有效截止', version:'版本',
    status:'记录状态', reason:'原因', label:'说明', instrument_id:'标的编号', security_id:'证券编号', symbol:'代码',
    target_id:'目标包', target_qty:'目标数量', rank:'排名', score:'评分', score_batch_id:'评分批次',
    action:'动作', weight:'权重', cash_weight:'现金权重', constraint:'约束',
    origin_strategy_id:'来源策略', max_order_qty:'单笔数量上限', max_positions:'持仓数上限',
    max_position_pct:'单股上限 (%)', peak_position_pct:'单股峰值 (%)', max_gross_exposure_pct:'总敞口上限 (%)',
    max_drawdown_pct:'最大回撤 (%)', limit:'限额', trigger_value:'触发值', decision:'原决定',
    limit_action:'超限处置', drawdown_action:'回撤处置', policy_sha256:'规则摘要', receipt_sha256:'原决定回执摘要',
    order_id:'委托', fill_id:'成交', intent_id:'意图编号', decision_run_id:'原决策批次', decision_sha256:'原风控回执摘要',
    order_sha256:'委托摘要', strategy_target_sha256:'策略目标摘要', strategy_receipt_sha256:'策略回执摘要',
    order_report_sha256:'委托前报告摘要', judgment_sha256:'判断摘要', score_sha256:'评分摘要', route:'路径',
    side:'方向', state:'委托状态', requested_quantity:'委托量', filled_quantity:'已成量', cancelled_quantity:'已撤量',
    quantity:'数量', price:'成交价', notional:'成交金额', fee:'费用', missing_reason:'缺失原因',
    event_seq:'事件序号', event_at:'事件时间', event_ledger_id:'账本',
    cash:'现金', settled_cash:'已结算', frozen_cash:'冻结', available_cash:'可用', cost:'成本', mark:'估值价', pnl:'盈亏',
    start_at:'起点', end_at:'截止', opening_nav:'期初净值', closing_nav:'期末净值', nav:'净资产',
    fees:'费用', fees_cents:'费用 (美分)', nav_cents:'净资产 (美分)', net_return_pct:'净收益 (%)',
    return_basis:'收益口径', market_benchmark_id:'市场基准', equal_weight_benchmark_id:'等权基准'
  };
  const present = v => v != null && v !== '';
  const keys = s => s.split(' ');
  const security = r => r.instrument_id ?? r.security_id;
  const missing = (r, fields) => keys(fields).some(k => !present(r[k]));
  const cash = 'cash settled_cash frozen_cash available_cash';
  const captions = {
    action:{hold:'续持', restricted:'受限', exit_to_zero:'退出', set_target:'设定目标'},
    state:{filled:'全部成交', cancelled:'撤单', rejected:'拒单', partially_filled_cancelled:'部分成交后撤单',
      partial:'部分成交', partial_fill:'部分成交', partially_filled:'部分成交', accepted:'已受理',
      submit_unknown:'提交结果未知', cancel_unknown:'撤单结果未知', cancel_pending:'撤单待确认',
      pending:'待受理', expired:'已过期', not_submitted:'未提交'}
  };
  function fieldText(r, k) {
    const v = r[k], map = captions[k];
    return map && Object.hasOwn(map, v) ? map[v] + ' · ' + v : v;
  }

  // Compare decimal strings at a common precision without rounding money through Number.
  function compare(values, mismatch, message, gap) {
    if (values.some(v => !present(v))) return gap;
    if (values.some(v => !(typeof v === 'string' || Number.isSafeInteger(v)) ||
        !/^-?\d+(?:\.\d+)?$/.test(v))) return '数值格式待核';
    const parts = values.map(v => String(v).split('.'));
    const scale = Math.max(...parts.map(([, f = '']) => f.length));
    const ints = parts.map(([n, f = '']) => BigInt(n + f.padEnd(scale, '0')));
    return mismatch(...ints) && message;
  }

  // Compare peers in the original page before narrowing the visible rows.
  function conflicts(rows, group, fields) {
    const groups = new Map();
    const flagged = new Set();
    const columns = keys(fields);
    for (const r of rows) {
      const id = group(r);
      if (!id.every(present)) continue;
      const key = JSON.stringify(id);
      if (!groups.has(key)) groups.set(key, []);
      groups.get(key).push(r);
    }
    for (const peers of groups.values()) {
      for (const k of columns) {
        const linked = peers.filter(r => present(r[k]));
        const a = linked[0]?.[k];
        if (linked.some(r => a !== r[k] && compare([a, r[k]], (x, y) => x !== y, true))) {
          linked.forEach(r => flagged.add(r));
        }
      }
    }
    return flagged;
  }

  const pages = {
    portfolio: {
      title:'目标包核对', group:'目标包', id:r => r.target_id,
      views:[
        ['目标与约束', 'target_id target_qty action weight cash_weight constraint',
          '核对同包同证券的目标数量及权重，再检查同包现金权重。仅查看原值，不合计筛选后的权重。'],
        ['评分与去留', 'score_batch_id rank score action constraint valid_until',
          '按评分批次、续持、退出或受限动作检索。缺少原动作时，不从数量推断。']
      ],
      check(rows) {
        const legs = conflicts(rows, r => [r.target_id, security(r)], 'target_qty weight');
        const funds = conflicts(rows, r => [r.target_id], 'cash_weight');
        return r => [
          (!security(r) || missing(r, 'target_id target_qty')) && '目标或证券信息不全',
          legs.has(r) && '同包同证券目标不一致', funds.has(r) && '同包现金权重不一致',
          missing(r, 'score_batch_id rank score action') && '评分或动作待补',
          missing(r, 'weight cash_weight') && '权重待补'
        ];
      }
    },
    risk: {
      title:'风险限制复核', group:'策略范围', id:r => r.origin_strategy_id ?? '未列策略（核对账户范围）',
      views:[
        ['账户与策略', 'origin_strategy_id max_positions max_order_qty max_position_pct peak_position_pct max_gross_exposure_pct max_drawdown_pct',
          '仅对照同一行的单股峰值和上限。账户和策略限额分开看，峰值差异不改写原决定。'],
        ['触发与处理', 'target_id limit trigger_value decision action limit_action drawdown_action',
          '对照触发值、原决定与处理记录。规则中的预设动作不能证明实际执行。展开来源核对回执。']
      ],
      extra:'receipt_sha256 policy_sha256',
      check() {
        return r => [
          compare([r.peak_position_pct, r.max_position_pct], (p, m) => p > m, '单股峰值高于上限', '单股峰值或上限待补'),
          missing(r, 'limit trigger_value') && '触发对照资料不全',
          missing(r, 'decision receipt_sha256') && '原决定或回执待补',
          !r.policy_sha256 && '规则摘要待补'
        ];
      }
    },
    execution: {
      title:'委托与成交追踪', group:'委托', id:r => r.order_id,
      views:[
        ['委托状态', 'target_id order_id state requested_quantity filled_quantity cancelled_quantity',
          '按目标或委托查拒单、撤单和部分成交。已成量与已撤量之和不得超过委托量。未知状态先查原委托。'],
        ['逐笔成交', 'order_id fill_id side quantity price notional fee event_seq',
          '按委托追到成交和账本。核对单笔数量 × 价格与成交金额，单笔成交不能证明整单完成。']
      ],
      extra:'intent_id decision_run_id decision_sha256 order_sha256 origin_strategy_id route strategy_target_sha256 strategy_receipt_sha256 order_report_sha256 score_sha256 judgment_sha256 missing_reason event_at event_ledger_id',
      check() {
        return r => [
          (r.missing_reason || missing(r, 'order_id target_id decision_run_id decision_sha256 order_sha256')) && '原委托决策待核',
          (!r.state || ['submit_unknown','cancel_unknown','unknown'].includes(r.state)) && '状态未知，先查原委托',
          r.state && compare([r.requested_quantity, r.filled_quantity, r.cancelled_quantity],
            (q, f, c) => q < 0n || f < 0n || c < 0n || f + c > q ||
              (r.state === 'filled' && f !== q) ||
              (['rejected','not_submitted'].includes(r.state) && f !== 0n) ||
              (r.state === 'partially_filled_cancelled' && (f === 0n || c === 0n)) ||
              (['cancelled','expired','partially_filled_cancelled'].includes(r.state) && f + c !== q),
            '委托数量不平', '委托数量待补'),
          r.fill_id && missing(r, 'event_seq event_ledger_id') && '成交账本定位待补',
          r.fill_id && compare([r.quantity, r.price, r.notional, 1],
            (q, p, n, unit) => q * p !== n * unit, '成交金额不符', '单笔成交数值待补')
        ];
      }
    },
    holdings: {
      title:'账本与持仓核对', group:'账本与序号', id:r => !missing(r, 'event_ledger_id event_seq') ? r.event_ledger_id + ' · ' + r.event_seq : null,
      views:[
        ['资金分项', cash + ' nav event_seq',
          '核对已结算减冻结是否等于可用。同一账本、同一序号重复显示的现金不累加。'],
        ['持仓明细', 'quantity cost mark pnl event_ledger_id event_seq event_at',
          '按证券定位成本、估值和盈亏，展开查看原始证据。账本截止序号不一定是该证券最后一笔成交。']
      ],
      check(rows) {
        const balances = conflicts(rows, r => [r.event_ledger_id, r.event_seq], cash);
        return r => [
          missing(r, 'event_ledger_id event_seq') && '账本定位不全',
          balances.has(r) && '同一账本截面资金不一致',
          compare([r.settled_cash, r.frozen_cash, r.available_cash], (s, f, a) => s - f !== a, '可用资金不符', '资金分项待补'),
          security(r) && missing(r, 'quantity cost mark') && '持仓资料不全'
        ];
      }
    },
    performance: {
      title:'复盘窗口对照', group:'统计窗口', id:r => !missing(r, 'start_at end_at') ? r.start_at + ' → ' + r.end_at : null,
      views:[
        ['净值与费用', 'start_at end_at opening_nav closing_nav fees net_return_pct max_drawdown_pct',
          '按原报告窗口核对起止顺序、期末净值与费用的美分记录。不从净值差推算收益。'],
        ['双基准与依据', 'market_benchmark_id equal_weight_benchmark_id return_basis net_return_pct max_drawdown_pct',
          '核对两类基准编号与收益口径。编号不能代替基准收益。按原证据编号追查判断与成交，缺少关联时保留待核。']
      ],
      extra:'nav nav_cents fees_cents',
      check() {
        return r => [
          !(Date.parse(r.start_at) <= Date.parse(r.end_at)) && '窗口缺失或起止异常',
          compare([r.closing_nav, r.nav_cents], (x, cents) => x * 100n !== cents, '期末净值与美分不符', '净值对照待补'),
          compare([r.fees, r.fees_cents], (x, cents) => x * 100n !== cents, '费用与美分不符', '费用对照待补'),
          missing(r, 'market_benchmark_id equal_weight_benchmark_id') ? '双基准未齐' :
            r.market_benchmark_id === r.equal_weight_benchmark_id && '双基准编号相同',
          missing(r, 'return_basis net_return_pct max_drawdown_pct') && '收益或回撤口径待补'
        ];
      }
    }
  };

  // These controls never read account records. All monetary arithmetic is in cents.
  const money = n => {
    const a = n < 0n ? -n : n;
    return (n < 0n ? '−' : '') + (a / 100n) + '.' + String(a % 100n).padStart(2, '0');
  };
  const exercises = {
    risk: {
      title:'合并风险与资金占用',
      hint:'两笔同业买入。冻结含已有挂单，只扣一次。行业敞口含原仓和挂单，费用只计入资金需求。',
      examples:['资金不足与行业超限', '资金充足但容量不足'],
      alternate:{settled:'1200', sectorlimit:'20', capacity:'10'},
      fields:{
        policy:['政策状态', '有效版', ['有效版','仅有草案','政策过期','同刻版本冲突']],
        scope:['账户与证据', '隔离账户 · 同策略', ['隔离账户 · 同策略','混入真实账户','策略报告错配','缺少原始证据','账户快照已变']],
        quote:['市场与委托状态','报价有效',['报价有效','报价过期','已停牌','委托过期','旧单状态未知']],
        settled:['已结算现金','1000'], frozen:['已有冻结','200'], fees:['两笔合计费用','2'],
        qty:['策略 A 买入股数','40','shares'], price:['A 每股价格','10'], capacity:['A 容量上限（股）','50','shares'],
        other:['策略 B 买入金额','400'], equity:['账户净值','5000'], exposure:['原同行业敞口','0'],
        sectorlimit:['行业上限（%）','15']
      },
      check(v, notes) {
        if (v.policy !== '有效版') notes.push(v.policy + '，核实生效版本');
        if (v.scope !== '隔离账户 · 同策略') notes.push(v.scope + '，原决定不可沿用');
        if (v.quote !== '报价有效') notes.push(v.quote === '旧单状态未知'
          ? '暂停新增，按原委托号查询，不自动平仓' : v.quote + '，需重新核对行情与时效');
        if (!v.qty || !v.price || !v.equity || v.sectorlimit > 10000n) {
          notes.push('股数、价格和净值须大于零，行业上限不得超过 100%');
          return '';
        }
        const available = v.settled - v.frozen;
        const purchases = v.qty * v.price + v.other;
        const need = purchases + v.fees;
        const sector = v.exposure + purchases;
        if (available < need) notes.push('资金不足，差 ' + money(need - available));
        if (!v.capacity) notes.push('容量为零，不可新增');
        else if (v.qty > v.capacity) notes.push('超出容量 ' + (v.qty - v.capacity) + ' 股，不改原数量');
        if (sector * 10000n > v.equity * v.sectorlimit) notes.push('合并行业超限，上限 ' + money(v.sectorlimit) + '%');
        return '可用 ' + money(available) + ' · 含费需要 ' + money(need) +
          ' · 合并行业敞口 ' + money(sector) + ' / 限额 ' + money(v.equity * v.sectorlimit / 10000n);
      }
    },
    execution: {
      title:'目标差额与原委托回报',
      hint:'单笔买单，期初持仓不含本单成交。只核对已有回报，撤单未确认时仍计入挂单余量。人工与目标来源均需风控复核。',
      examples:['部分成交，撤单待查', '撤余已确认'],
      alternate:{ordered:'10', filled:'4', cancelled:'6', reply:'已撤余量'},
      fields:{
        target:['目标股数','100','shares'], opening:['期初股数','60','shares'], ordered:['原委托股数','20','shares'],
        filled:['累计确认成交（股）','5','shares'], cancelled:['确认撤销（股）','0','shares'],
        reply:['最新回报','撤单超时',['处理中','撤单超时','已撤余量','全部成交','拒单','提交结果未知','回报乱序或缺号']],
        limitprice:['原买入限价','10.50'], fillprice:['已报成交价','10'],
        intent:['意图与回执','编号及内容一致',['编号及内容一致','重复回报','同编号内容改变','原风控回执缺失','政策或账户已变']]
      },
      check(v, notes) {
        if (!['编号及内容一致','重复回报'].includes(v.intent)) notes.push(v.intent + '，拒绝沿用原决定');
        if (v.intent === '重复回报') notes.push('重复回报只核对一次，不累加');
        if (['提交结果未知','回报乱序或缺号'].includes(v.reply)) {
          notes.push(v.reply + '，先查原委托号，不回退或重发');
          return '';
        }
        if (v.reply === '拒单') {
          notes.push(v.filled || v.cancelled ? '拒单与成交或撤销数量冲突' : '拒单，查原风控理由及回执，不重发');
          return '';
        }
        const left = v.ordered - v.filled - v.cancelled;
        if (!v.ordered || left < 0n || (v.reply === '处理中' && !left) ||
            (v.reply === '全部成交' && v.filled !== v.ordered) ||
            (v.reply === '已撤余量' && (!v.cancelled || left !== 0n)) ||
            (v.reply === '撤单超时' && (v.cancelled || !left))) {
          notes.push('回报与委托数量不平，先查累计成交和确认撤量');
          return '';
        }
        if (!v.limitprice || (v.filled && (!v.fillprice || v.fillprice > v.limitprice))) {
          notes.push('买入限价无效或成交价超限，核对原始报价');
          return '';
        }
        const held = v.opening + v.filled;
        const gap = v.target - held - left;
        if (v.reply === '撤单超时') notes.push('撤单待查，不释放余量，不重复提交');
        return '已确认持仓 ' + held + ' 股 · 仍占用 ' + left + ' 股 · 目标差额 ' + gap + ' 股' +
          (gap === 0n ? '（无需新增）' : '');
      }
    },
    holdings: {
      title:'逐笔账本对账',
      hint:'单一证券、单笔已确认成交，无其他出入金。参考价偏差单列，不重复扣费。只对已对平股数核对单股风险，不含未成交量。',
      examples:['买入后核账', '卖出后核账'],
      alternate:{side:'卖出', beforeqty:'10', traded:'4', reference:'10.25', closing:'1039', afterqty:'6', reported:'1039'},
      fields:{
        side:['方向','买入',['买入','卖出']], event:['成交证据','唯一成交',['唯一成交','相同成交重放','同编号量价冲突','证券身份未知']],
        settlement:['结算依据','美元 · 日历已核',['美元 · 日历已核','币种待核','结算日历缺失','费用规则缺失']],
        openingcash:['期初现金','1000'], beforeqty:['期初股数','0','shares'], traded:['确认成交股数','10','shares'],
        deal:['每股成交价','10'], fee:['成交费用','1'], reference:['参考价','10'],
        closing:['账本期末现金','899'], afterqty:['账本期末股数','10','shares'], unsettled:['期末未结算款','0'],
        reserved:['期末冻结','0'], reported:['账本可用现金','899'],
        markprice:['期末估值价（可留空）','10','optional'], netassets:['期末账户净值','1000'], stocklimit:['单股上限（%）','10']
      },
      check(v, notes) {
        if (['同编号量价冲突','证券身份未知'].includes(v.event) || v.settlement !== '美元 · 日历已核') {
          if (v.settlement !== '美元 · 日历已核') notes.push(v.settlement + '，余额待核');
          if (['同编号量价冲突','证券身份未知'].includes(v.event)) notes.push(v.event + '，需核对原成交');
          return '';
        }
        if ((!v.traded && v.fee) || (v.traded && !v.deal) || !v.reference) {
          notes.push('价格须为正，零成交不得收取成交费');
          return '';
        }
        const change = v.side === '买入' ? v.traded : -v.traded;
        const position = v.beforeqty + change;
        const balance = v.openingcash - change * v.deal - v.fee;
        const available = balance - v.unsettled - v.reserved;
        if (position < 0n) notes.push('卖出超过期初持仓');
        if (available < 0n) notes.push('余额不足以覆盖未结算款与冻结');
        if (position !== v.afterqty) notes.push('持仓不符');
        if (balance !== v.closing) notes.push('账面现金不符');
        if (available !== v.reported) notes.push('可用现金不符');
        let risk = '';
        if (position !== v.afterqty) notes.push('股数未对平，暂不核算敞口');
        else if (position && !v.markprice) notes.push('本证券估值缺失或无效，风险覆盖不全');
        else if (!v.netassets || v.stocklimit > 10000n) notes.push('净值须为正，单股上限不得超过 100%');
        else {
          const value = position * (v.markprice ?? 0n);
          risk = ' · 已确认持仓市值 ' + money(value);
          if (value * 10000n > v.netassets * v.stocklimit) notes.push('已确认持仓超过单股上限 ' + money(v.stocklimit) + '%');
        }
        return (v.event === '相同成交重放' ? '同笔只计一次 · ' : '') + '应有持仓 ' + position +
          ' 股 · 账面现金 ' + money(balance) + ' · 可用 ' + money(available) +
          ' · 相对参考价成本 ' + money(change * (v.deal - v.reference)) + risk;
      }
    }
  };

  function exercisePanel(spec) {
    if (!spec) return '';
    const fields = Object.entries(spec.fields).map(([key, [label, , type]]) =>
      `<label>${label}${Array.isArray(type)
        ? `<select data-${key}><option value="">请选择</option>${type.map(t => `<option>${t}</option>`).join('')}</select>`
        : `<input data-${key} autocomplete="off" maxlength="15" inputmode="${type === 'shares' ? 'numeric' : 'decimal'}">`}</label>`);
    return `<section class="panel"><div class="panel-h"><h2>${spec.title}</h2><span class="badge warn">隔离核对 · 人工样例</span></div>
      <p class="muted">${spec.hint} 金额单位为美元。仅在本页核算，不保存、不下单。</p>
      <div class="row"><button class="btn small" type="button" data-first>${spec.examples[0]}</button>
      <button class="btn small" type="button" data-second>${spec.examples[1]}</button>
      <button class="btn small" type="button" data-empty>清空手填</button></div>
      <div class="checks">${fields.join('')}</div>
      <div aria-live="polite"><p data-totals></p><p data-verdict></p></div></section>`;
  }

  function bindExercise(spec, part) {
    const fields = Object.entries(spec.fields);
    function update() {
      const values = {}, notes = [];
      for (const [key, [label, , type]] of fields) {
        const input = part(key).value.trim();
        if (!input && type === 'optional') continue;
        if (Array.isArray(type)) {
          if (!type.includes(input)) notes.push(label + '待选');
          else values[key] = input;
        } else if (!input) notes.push(label + '缺失');
        else if (type === 'shares') {
          if (/^\d{1,12}$/.test(input)) values[key] = BigInt(input);
          else notes.push(label + '须为非负整数');
        } else if (/^\d{1,12}(?:\.\d{1,2})?$/.test(input)) {
          const [whole, cents = ''] = input.split('.');
          values[key] = BigInt(whole + cents.padEnd(2, '0'));
        } else notes.push(label + '须为非负数，最多两位小数');
      }
      part('totals').textContent = notes.length ? '' : spec.check(values, notes);
      part('verdict').className = notes.length ? 'warn' : 'muted';
      part('verdict').textContent = notes.length ? '待核 · ' + notes.join('。') : '所填字段未见差异，仅限样例，不构成放行。';
    }
    function load(example) {
      for (const [key, [, initial]] of fields) {
        part(key).value = example ? example[key] ?? initial : '';
      }
      update();
    }
    for (const [key, [, , type]] of fields) {
      part(key)[Array.isArray(type) ? 'onchange' : 'oninput'] = update;
    }
    part('first').onclick = () => load({});
    part('second').onclick = () => load(spec.alternate);
    part('empty').onclick = () => load(null);
    load({});
  }

  function mount(root, { records, esc }, page, exercise) {
    const rows = Array.isArray(records) ? records.filter(r =>
      r?.record_id && r.source_ref && r.available_at && !r.schema) : [];
    const fields = [...new Set(keys([
      'record_id instrument_id security_id symbol label status reason',
      ...page.views.map(v => v[1]), page.extra,
      'available_at valid_until source_ref source_sha256 evidence_ref evidence_ids version'
    ].filter(Boolean).join(' ')))];
    const check = page.check(rows);
    const groups = [...new Set(rows.map(page.id).filter(present))];
    const value = v => Array.isArray(v) ? v.join('、') : String(v ?? '');
    const display = v => present(v) ? esc(value(v)) : '—';
    const items = rows.map(r => {
      const notes = [...new Set(check(r).filter(Boolean))];
      const text = fields.map(k => value(fieldText(r, k))).concat(notes).join('\n').toLowerCase();
      return {r, notes, text};
    });

    root.innerHTML = `<section class="panel">
      <div class="panel-h"><h2>${page.title}</h2><span class="muted">仅核对本页记录 · 不改变原状态</span></div>
      <div class="row">
        <label class="field">核对视图<select data-view>${page.views.map(([name], i) =>
          `<option value="${i}">${name}</option>`).join('')}</select></label>
        <label class="field">${page.group}<select data-group><option value="">全部</option>${groups.map((id,i) =>
          `<option value="${i}">${display(id)}</option>`).join('')}</select></label>
        <label class="field">查找<input data-query type="search" autocomplete="off" placeholder="编号、字段值或来源"></label>
        <label><input data-review type="checkbox"> 仅看待核</label>
        <button class="btn small" type="button" data-clear>清除筛选</button>
      </div>
      <p class="muted" data-hint></p><p data-count aria-live="polite"></p>
      <div class="table-wrap" data-results></div>
    </section>${exercisePanel(exercise)}`;
    const part = key => root.querySelector('[data-' + key + ']');
    if (exercise) bindExercise(exercise, part);
    const view = part('view'), group = part('group'), query = part('query'), review = part('review');
    function render() {
      const [name, columns, hint] = page.views[Number(view.value)];
      const keysShown = keys(columns);
      const search = query.value.trim().toLowerCase();
      const filtered = items.filter(({ r, notes, text }) =>
        (group.value === '' || page.id(r) === groups[Number(group.value)]) &&
        (!review.checked || notes.length) && text.includes(search));
      part('hint').textContent = hint;
      part('count').textContent = rows.length
        ? `当前 ${filtered.length} / ${rows.length} 条 · 待核 ${filtered.filter(item => item.notes.length).length} 条 · — 表示未提供`
        : '暂无可审阅记录。可先切换核对视图，再从主控查询有权限的运行。';
      const body = filtered.map(({ r, notes }) => {
        const details = fields.filter(k => present(r[k])).map(k =>
          `<div class="kv"><span>${labels[k]}</span><span>${display(r[k])}</span></div>`).join('');
        return `<tr><td><details><summary>${display(r.symbol ?? security(r) ?? r.label ?? r.record_id)} · 追溯</summary>
          ${details}</details></td>${keysShown.map(k => `<td>${display(fieldText(r, k))}</td>`).join('')}
          <td>${notes.map(note => `<span class="badge warn">${note}</span>`).join(' ')}</td></tr>`;
      }).join('');
      part('results').innerHTML = `<table aria-label="${name}"><thead><tr><th scope="col">记录与来源</th>
        ${keysShown.map(k => `<th scope="col">${labels[k]}</th>`).join('')}<th scope="col">待核提示</th></tr></thead>
        <tbody>${body || `<tr><td colspan="${keysShown.length + 2}">${rows.length ? '没有匹配记录，可清除筛选。' : '等待原记录'}</td></tr>`}</tbody></table>`;
    }
    view.onchange = group.onchange = review.onchange = query.oninput = render;
    part('clear').onclick = () => {
      group.value = query.value = '';
      review.checked = false;
      render();
    };
    render();
  }

  for (const [key, page] of Object.entries(pages)) {
    sections[key] = (root, ctx) => mount(root, ctx, page, exercises[key]);
  }
})();
