;(()=>{
  'use strict';
  const checks = window.PortalChecks ??= {};

  // All clocks are UTC on one synthetic trading day. No browser clock or local timezone.
  const time = text => {
    const match = /^([01]\d|2[0-3]):([0-5]\d)(?::([0-5]\d))?$/.exec(text);
    return match ? Number(match[1])*3600 + Number(match[2])*60 + Number(match[3] || 0) : null;
  };
  const clock = seconds => [Math.floor(seconds/3600), Math.floor(seconds/60)%60, seconds%60]
    .map(n => String(n).padStart(2, '0')).join(':');
  const integer = text => /^\d{1,18}$/.test(text) ? BigInt(text) : null;
  function decimal(text) {
    if (!/^\d{1,16}(?:\.\d{1,2})?$/.test(text)) return null;
    const [units, fraction = ''] = text.split('.');
    return BigInt(units + fraction.padEnd(2, '0'));
  }
  const fixed = n => (n/100n) + '.' + String(n%100n).padStart(2, '0');
  const percent = (value, nav) => fixed((value*10000n + nav - 1n)/nav) + '%';

  const groups = [
    ['policy', '政策生效与替换', '只比较同一账户和策略。草案不参与选版，已撤回或已过期的新版不能回退到旧版。', {
      at:['复核时刻 UTC','15:00:15'],
      first:['P1 状态','已确认',['已确认','未确认','草案','已撤回']],
      start1:['P1 生效时刻','14:00'], end1:['P1 失效时刻','20:00'],
      second:['P2 状态','草案',['草案','已确认','未确认','已撤回']],
      prior:['P2 替代版本','P1',['P1','无前版','其他版本']],
      start2:['P2 生效时刻','14:45'], visible2:['P2 首次可见','14:40'], end2:['P2 失效时刻','19:00']
    }],
    ['order', '委托条件与策略报告', '固定标的 DEMO-A，策略 S1 第 3 版。决策 14:59:45，最早执行 14:59:55。参考价 10 美元，报告最多 30 股。卖出检查会扣除下方同向挂单。', {
      account:['委托账户','隔离 A',['隔离 A','隔离 B','真实账户']],
      snapshot:['账户快照版本','7'], currency:['委托币种','USD',['USD','EUR']],
      side:['委托方向','买入',['买入','卖出']], type:['价格条件','限价',['限价','市价']],
      quantity:['委托数量（股）','10'], limit:['保护限价（美元）','10.10'],
      expiry:['委托截止时刻','15:15'],
      report:['报告来源','S1 v3 买入',['S1 v3 买入','S1 v3 卖出','S2 v3 买入','S1 v2 买入','仅 approved=true','已撤回','无报告']],
      received:['报告收到时刻','14:59'], reportend:['报告截止时刻','15:10'],
      held:['卖出前持仓（股）','20'], locked:['受限股数','5']
    }],
    ['market', '报价、挂单与容量', '合成交易时段 14:30–21:00。报价须小于 60 秒，价差上限 0.50%。同向挂单占用一次，容量向下取整，不自动缩量。', {
      session:['行情状态','交易中',['交易中','停牌','日历缺失','休市']],
      observed:['报价观察时刻','14:59:50'], bid:['买一价（美元）','9.99'], ask:['卖一价（美元）','10.01'],
      volume:['一分钟成交量（股）','120'], rate:['最高参与率（%）','10'], pending:['同向挂单余量（股）','2']
    }],
    ['fault', '旧委托与异常处置', '未知或已过期的旧单先核原编号。恢复条件仅作提示，不发送查询或更改持仓。', {
      health:['连接与停止状态','正常',['正常','失联','数据陈旧','收到停止指令','状态缺失']],
      status:['旧委托状态','已确认挂单',['已确认挂单','提交结果未知','撤单结果未知','旧单过期']],
      original:['旧委托编号','DEMO-017'],
      plan:['应急预案','对账后人工复核',['对账后人工复核','未配置','已失效']]
    }],
    ['post', '部分成交后的持仓风险', '独立合成账本。A 买入前有 6 股，计划买 10 股。B 有 5 股。只认确认量，未成交部分不计入持仓。缺价时保留股数，暂不计算账户占比。', {
      filled:['A 已确认买入（股）','4'], markA:['A 估值价（美元）','10'], markB:['B 估值价（美元）','20'],
      cash:['账面现金（美元）','800'], nav:['账本净值（美元）','1000'], sector:['行业资料','已知',['已知','未知']],
      single:['单股上限（%）','12'], gross:['总敞口上限（%）','25']
    }]
  ];
  const fields = Object.assign({}, ...groups.map(g => g[3]));
  const base = Object.fromEntries(Object.entries(fields).map(([key, field]) => [key, field[1]]));
  const cases = [
    ['基准样例','policy',{}],
    ['同刻冲突','policy',{second:'已确认', start2:'14:00'}],
    ['回执过期','policy',{at:'15:00:50'}],
    ['策略错配','order',{report:'S2 v3 买入'}],
    ['15 股超限','market',{quantity:'15'}],
    ['未知委托','fault',{status:'撤单结果未知', plan:'未配置'}],
    ['部分成交缺价','post',{markB:''}],
    ['非法数量','order',{quantity:'-1'}],
    ['新版过期','policy',{second:'已确认',end2:'15:00:15'}]
  ];

  function selectPolicy(v, at, issues) {
    const events = [];
    for (const [id, state, start, visible, expiry] of [
      ['P1',v.first,v.start1,v.start1,v.end1], ['P2',v.second,v.start2,v.visible2,v.end2]
    ]) {
      if (state === '草案') continue;
      const from = time(start), known = time(visible);
      if (from === null || known === null) {
        issues.push(id + ' 的生效或可见时刻无效');
        return null;
      }
      if (Math.max(from, known) <= at) events.push({id, state, from, known, end:time(expiry)});
    }
    const current = events.at(-1);
    let error;
    if (!current) error = '没有可见且已生效的政策';
    else if (events.length === 2 && events[0].from === current.from) error = '同刻版本冲突：P1 与 P2';
    else if (current.id === 'P2' && (v.prior !== (events.length === 1 ? '无前版' : 'P1') || current.from < events[0].from))
      error = 'P2 替代链不符，核对可见前版与生效顺序';
    else if (current.state !== '已确认') error = current.id + ' ' + current.state + '，不可采用';
    else if (current.end === null || current.end <= current.from) error = current.id + ' 有效期无效';
    else if (at >= current.end) error = current.id + ' 已过期，不能沿用旧版';
    if (error) {
      issues.push(error);
      return null;
    }
    return current;
  }

  function reviewOrder(v, at, policy, issues) {
    const qty = integer(v.quantity), price = decimal(v.limit), expiry = time(v.expiry);
    if (!qty) issues.push('委托数量必须是正整数股');
    if (!price) issues.push('保护限价必须是正数，最多两位小数');
    else if (v.side === '买入' ? price < 1000n : price > 1000n) issues.push('保护限价与参考价方向不符');
    else if (price < 980n || price > 1020n) issues.push('价格偏离参考价超过 2%');
    if (v.account !== '隔离 A') issues.push('账户错配，禁止混用真实账户或其他隔离账户');
    if (v.currency !== 'USD') issues.push('仅核对美元委托');
    if (v.type !== '限价') issues.push('仅支持保护限价');
    if (v.snapshot !== '7') issues.push('账户快照已变或缺失，须重新对账');
    if (v.report !== 'S1 v3 ' + v.side) issues.push('报告策略、版本或方向不符，缺证、撤销及自报批准均无效');
    if (qty > 30n) issues.push('超过报告上限 30 股');
    if (policy && Math.max(policy.from, policy.known) > time('14:59:45')) issues.push('决策时尚不可用的政策，需重新决策');
    if (expiry === null || expiry <= time('14:59:55')) issues.push('委托截止时刻无效，须晚于最早执行时刻');
    else if (at >= expiry) issues.push('委托已过期');
    if (at !== null && at < time('14:59:55')) issues.push('未到最早执行时刻');
    const received = time(v.received), until = time(v.reportend);
    if (received === null || until === null || received >= until) issues.push('策略报告时间无效');
    else {
      if (received > time('14:59:45')) issues.push('报告在决策后才收到，不可回填');
      if (at >= until) issues.push('策略报告已过期');
    }
    if (v.side === '卖出' && v.status === '已确认挂单' && v.original) {
      const held = integer(v.held), locked = integer(v.locked), pending = integer(v.pending);
      if ([held, locked, pending].includes(null) || locked + pending > held) issues.push('持仓、受限或挂单占用不符');
      else {
        const free = held - locked - pending;
        if (qty > free) issues.push('可卖数量不足，扣除受限与挂单后仅余 ' + free + ' 股');
        return '可卖 ' + free + ' 股';
      }
    }
    return qty ? '原数量 ' + qty + ' 股' : '';
  }

  function market(v, at, issues) {
    const observed = time(v.observed), open = time('14:30');
    if (v.session !== '交易中') issues.push(v.session + '，暂停价格核对');
    if (at === null || at < open || at >= time('21:00')) issues.push('不在合成交易时段内');
    if (observed === null || observed < open || observed > at) issues.push('报价时刻无效或晚于复核时刻');
    else if (at - observed >= 60) issues.push('报价已过期，请刷新');
    const bid = decimal(v.bid), ask = decimal(v.ask);
    if (!bid || !ask || ask < bid) issues.push('报价无效，须有正数买卖价且卖价不低于买价');
    const incomplete = issues.length > 0 || v.status !== '已确认挂单' || !v.original;
    if (bid && ask && (ask - bid)*20000n > 50n*(ask + bid)) issues.push('买卖价差超过 0.50%');
    const volume = integer(v.volume), pending = integer(v.pending), rate = decimal(v.rate);
    const qty = integer(v.quantity);
    if (volume === null) issues.push(v.volume ? '成交量须为非负整数' : '缺少成交量，容量未知');
    if (pending === null) issues.push('挂单余量须为非负整数');
    if (rate === null || rate > 10000n) issues.push('参与率须在 0% 到 100% 之间');
    if (incomplete || volume === null || pending === null || rate === null || rate > 10000n) return '容量待核';
    const room = volume*rate/10000n - pending;
    const cap = room > 0n ? room : 0n;
    if (volume === 0n) issues.push('零成交量，无可用容量');
    else if (qty > cap) issues.push('超出容量 ' + (qty-cap) + ' 股，保留原数量');
    return '窗口容量 ' + cap + ' 股';
  }

  function faults(v, issues) {
    if (v.health !== '正常') issues.push(v.health + '，暂停新增');
    if (v.status !== '已确认挂单' || !v.original) {
      issues.push('暂停新增，' + (v.original ? '查原号 ' + v.original : '请补原委托编号') + '，不要重发');
    }
    if (v.plan !== '对账后人工复核') issues.push('预案' + v.plan + '，待人工处理，不自动清仓');
    return issues.length ? '保留原持仓' : '';
  }

  // Immutable comparison only. Editing a draft cannot issue or renew the sample receipt.
  const receipt = {
    issued:time('15:00'), end:time('15:00:50'), policy:'P1',
    order:{account:'隔离 A', snapshot:'7', currency:'USD', side:'买入', type:'限价',
      report:'S1 v3 买入', received:time('14:59'), reportend:time('15:10'),
      quantity:10n, limit:1010n, expiry:time('15:15')},
    context:{start1:time('14:00'), end1:time('20:00'), observed:time('14:59:50'),
      bid:999n, ask:1001n, pending:2n, volume:120n, rate:1000n, original:'DEMO-017',
      held:20n, locked:5n}
  };
  function recheck(v, at, policy, reasons) {
    if (at === null || at < receipt.issued) reasons.push('复核时刻无效或早于原回执');
    if (at >= receipt.end) reasons.push('原回执已过期，截止 15:00:50');
    if (policy?.id !== receipt.policy) reasons.push('原政策 P1 已不适用');
    const changed = [];
    for (const [key, original] of Object.entries({...receipt.order, ...receipt.context})) {
      let current = v[key];
      if (typeof original === 'number') current = time(current);
      if (typeof original === 'bigint') current = ['limit','bid','ask','rate'].includes(key)
        ? decimal(current) : integer(current);
      if (current !== original) changed.push(fields[key][0]);
    }
    if (changed.length) reasons.push('绑定变化：' + changed.join('、'));
  }

  function snapshot(v, notes) {
    const filled = integer(v.filled);
    if (filled === null || filled > 10n) {
      notes.push('已确认买入量须为 0 至 10 的整数');
      return '无法确定持仓';
    }
    const count = 6n + filled;
    const delta = filled === 10n ? '与计划一致' : '较计划少 ' + (10n-filled) + ' 股';
    const summary = 'A 持仓 ' + count + ' 股，' + delta + ' · B 持仓 5 股';
    const a = decimal(v.markA), b = decimal(v.markB);
    if (!a) notes.push('DEMO-A ' + count + ' 股缺少有效报价');
    if (!b) notes.push('DEMO-B 5 股缺少有效报价');
    if (v.sector !== '已知') notes.push('行业未知，风险覆盖不全');
    if (notes.length) return summary + ' · 仅局部覆盖，不列账户比例';
    const cash = decimal(v.cash), nav = decimal(v.nav);
    const single = decimal(v.single), gross = decimal(v.gross);
    const first = a*count, second = b*5n, total = first+second;
    if (!nav || cash === null || cash+total !== nav) notes.push('净值须为正且等于现金与已确认持仓市值之和');
    if (single === null || gross === null || single > 10000n || gross > 10000n) notes.push('敞口上限须在 0% 到 100% 之间');
    if (notes.length) return summary;
    const ratios = [];
    for (const [name, amount, limit] of [['A',first,single],['B',second,single],['总敞口',total,gross]]) {
      const cap = nav*limit/10000n;
      ratios.push(name + ' ' + percent(amount, nav));
      if (amount > cap) notes.push(name + ' 超过 ' + fixed(limit) + '% 上限，超额 ' + fixed(amount-cap) + ' 美元');
    }
    return summary + ' · ' + ratios.join(' / ');
  }

  function input(key, [label, , options]) {
    const attributes = 'data-ex="' + key + '" autocomplete="off"';
    const control = options
      ? `<select ${attributes}>${options.map(t => `<option>${t}</option>`).join('')}</select>`
      : `<input ${attributes} maxlength="40" spellcheck="false">`;
    return `<label class="field">${label}${control}</label>`;
  }

  checks.risk = (root, {esc}) => {
    const get = key => root.querySelector('[data-ex="' + key + '"]');
    root.innerHTML = `<details class="panel revision">
      <summary>隔离风控复核 · 合成示例与手填核对</summary>
      <p>仅在页面内对照，不生成委托或授权。时间为同一合成交易日的 UTC，格式为时:分:秒，截止时刻即失效。金额与百分比最多两位小数。</p>
      <div class="row">${cases.map(([label], i) =>
        `<button type="button" class="btn small" data-ex="case${i}">${label}</button>`).join('')}</div>
      <small>点击示例会替换全部手填值。修改任一字段即时复核，离开页面不保存。</small>
      <div role="status" aria-live="polite" data-ex="result"></div>
      <details class="trace"><summary>查看原合成回执 DEMO-R1 的核对依据</summary>
        <p>隔离 A · 快照 7 · USD · P1 · S1 v3 买入 DEMO-A 10 股，限价 10.10，订单截止 15:15。回执从 15:00 起有效，14:59:50 的报价满 60 秒即作废。</p>
        <p>报告 14:59 收到，15:10 失效。买一 9.99，卖一 10.01。成交量 120 股 × 10% − 同向挂单 2 股，窗口余量为 10 股。仅用于比对字段，不能认证真实回执。</p>
      </details>
      ${groups.map(([id, title, hint, spec]) =>
        `<details class="feature" data-ex="${id}Panel"><summary>${title}<small data-ex="${id}Tag"></small></summary>
          <p>${hint}</p><div class="checks">${Object.entries(spec).map(([key, field]) => input(key, field)).join('')}</div>
        </details>`).join('')}
    </details>`;

    function update() {
      const v = {};
      const notes = {policy:[], order:[], market:[], fault:[], post:[]};
      for (const [id,,, spec] of groups) {
        for (const [key, [label,, options]] of Object.entries(spec)) {
          v[key] = get(key).value.trim();
          if (options && !options.includes(v[key])) notes[id].push(label + '无效');
        }
      }
      const at = time(v.at);
      if (at === null) notes.policy.push('请填写有效的 UTC 复核时刻');
      const policy = at === null ? null : selectPolicy(v, at, notes.policy);
      const details = {
        policy: policy ? policy.id + ' 有效至 ' + clock(policy.end) : '无适用版本',
        order:reviewOrder(v, at, policy, notes.order),
        market:market(v, at, notes.market),
        fault:faults(v, notes.fault),
        post:snapshot(v, notes.post)
      };
      const reasons = [];
      recheck(v, at, policy, reasons);
      const warnings = [];
      for (const [id, title] of groups) {
        get(id + 'Tag').textContent = notes[id].length ? '待核 ' + notes[id].length + ' 项' : '已对照';
        if (id !== 'post' && notes[id].length) warnings.push([title, notes[id].join('。')]);
      }
      if (reasons.length) warnings.push(['回执复检', reasons.join('。')]);
      const verdict = warnings.length ? '暂停新增 · 原回执不可沿用' : '委托复检 · 合成回执字段一致，不构成放行';
      const postTitle = notes.post.length ? '独立持仓核对 · 需要复核' : '独立持仓核对';
      get('result').innerHTML = `<p class="${warnings.length ? 'warn' : 'muted'}"><strong>${verdict}</strong></p>
        <div class="row">${[details.policy,details.order,details.market,details.fault].filter(Boolean)
          .map(value => `<span class="badge">${esc(value)}</span>`).join('')}</div>
        ${warnings.length ? '<ul>' + warnings.map(([title, text]) =>
          `<li><strong>${title}</strong> · ${esc(text)}</li>`).join('') + '</ul>' : ''}
        <p><strong>${postTitle}</strong> · ${esc(details.post)}</p>
        ${notes.post.length ? `<p class="warn">${esc(notes.post.join('。'))}</p>` : ''}`;
    }

    function load([, active, changes]) {
      for (const [key, value] of Object.entries({...base, ...changes})) get(key).value = value;
      for (const [id] of groups) get(id + 'Panel').open = id === active;
      update();
    }
    for (const [key, [,, options]] of Object.entries(fields)) {
      get(key)[options ? 'onchange' : 'oninput'] = update;
    }
    cases.forEach((example, i) => { get('case' + i).onclick = () => load(example); });
    load(cases[0]);
  };
})();
