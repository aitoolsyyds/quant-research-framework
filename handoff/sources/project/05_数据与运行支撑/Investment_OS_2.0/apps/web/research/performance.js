;(() => {
  'use strict';
  const checks = window.PortalChecks ??= {};
  const groups = [
    ['账本与持仓', [
      ['book', '账本截面', '日期,账户,封存版本,现金,应收,应付,账面净值,外部净入金,时点,持仓条数。首行为起点；时点填期初或期末，出金填负数。'],
      ['marks', '持仓估值', '日期,证券,数量,单价,折算美元汇率,价格来源,原价或总回报,已入账分红,拆股倍数。无拆股填 1，纯现金留空。'],
      ['costs', '各期已入账费用', '期末日期,佣金,税费,融资,其他。无费用各填 0，留空代表未知。'],
      ['refs', '复现版本清单', '评分,目标,风控,成交,配置,撮合假设。只填版本代号，不填真实账号。'],
    ]],
    ['双基准与贡献', [
      ['bench', '基准分期收益（%）', '期末日期,基准甲,基准乙。与账本逐期对齐。'],
      ['basis', '基准可比条件', '每行填 甲或乙,名称,币种,净总回报,同池,完整。历史池保留当时有资格的退市证券，缺退出价填缺退出价。'],
      ['parts', '全期损益贡献（美元）', '证券或现金,历史行业,显性费用前损益。行业空白归入未知。'],
      ['strategies', '期末策略分账', '策略,现金,持仓市值,扣共享费用前损益。现金合计应已结算费用。共享费用单列，不平均分配。'],
      ['transfer', '策略间转股', '股数,转让价,转出方收款,接收方付款。两笔均填正金额。'],
      ['fill', '单笔执行偏差', '买或卖,股数,决策价,到达价,成交价,单笔费用。到达价未知可空。'],
      ['factor', '单因子解释', '因子名称,暴露,同期因子收益（%）。只作线性分解。'],
    ]],
    ['假设与分期压力核对', [
      ['review', '事前记录和事实', '假设,决策时刻,反馈可得时刻,发生或未发生,事前或回顾,留出或调参或事后切分。时刻用带时区 ISO 格式。'],
      ['stress', '追加成本情景', '起始期末日,结束期末日,各期追加基点。只选已有日期，100 基点等于 1%。'],
    ]],
  ];
  const sample = {
    book: '2025-01-31,A,V1,500,0,0,1000,0,期末,1\n2025-02-28,A,V1,500,0,0,1100,0,期末,1\n2025-03-31,A,V1,500,0,0,990,0,期末,1',
    marks: '2025-01-31,X,10,50,1,P1,原价,0,1\n2025-02-28,X,10,60,1,P2,原价,0,1\n2025-03-31,X,20,24.5,1,P3,原价,0,2',
    costs: '2025-02-28,1,0,0,0\n2025-03-31,1,0,0,0',
    refs: 'S1,T1,R1,F1,C1,M1',
    bench: '2025-02-28,5,2\n2025-03-31,-5,-2',
    basis: '甲,样本甲,USD,净总回报,同池,完整\n乙,样本乙,USD,净总回报,同池,完整',
    parts: 'X,工业,-10\n现金,,2', strategies: '长线,300,245,-5\n短线,200,245,-3',
    transfer: '2,10,20,20', fill: '买,10,10,,11,1', factor: '风格甲,0.5,-1',
    review: '收入增长,2025-01-01T14:00Z,2025-01-01T15:00Z,未发生,事前,事后切分',
    stress: '2025-02-28,2025-03-31,10',
  };
  const examples = {
    demo: ['合成示例 · 涨跌与拆股', sample],
    deposit: ['纯入金', {book: '2025-01-01,A,V1,100,0,0,100,0,期末,0\n2025-01-02,A,V1,200,0,0,200,100,期末,0',
      costs: '2025-01-02,0,0,0,0'}],
    price: ['反例 · 缺价格', {...sample, marks: sample.marks.replace(',60,', ',,')}],
    mixed: ['反例 · 混版本', {...sample, book: sample.book.replace('V1', 'V2')}],
    duplicate: ['反例 · 重复分红', {...sample, marks: sample.marks.replace('原价,0', '总回报,5')}],
    gap: ['反例 · 转股缺现金', {...sample, transfer: '2,10,0,0'}],
  };
  const require = (ok, msg) => { if (!ok) throw new Error(msg); };
  const fmt = n => Number.isFinite(n) ? (Math.abs(n) < 0.0000001 ? 0 : n).toFixed(2) : '不可算';
  const pct = n => Number.isFinite(n) ? fmt(n * 100) + '%' : '不可算';
  const sum = xs => xs.reduce((a, b) => a + b, 0);
  const compound = xs => xs.reduce((a, b) => a * (1 + b), 1) - 1;
  const sd = xs => {
    const mean = sum(xs) / xs.length;
    return Math.sqrt(sum(xs.map(x => (x - mean) ** 2)) / (xs.length - 1));
  };
  function num(s, label, min = -Infinity) {
    require(/^-?\d{1,12}(?:\.\d{1,8})?$/.test(s) && Number(s) >= min, label + '缺失或数值无效');
    return Number(s);
  }
  function rows(text, count, title) {
    return text ? text.split(/\r?\n/).map((line, i) => {
      const row = line.split(/[,，]/).map(x => x.trim());
      require(row.length === count, title + '第 ' + (i + 1) + ' 行需 ' + count + ' 列');
      return row;
    }) : [];
  }
  function single(text, n, title) {
    const list = rows(text, n, title);
    require(list.length === 1, title + '需一行');
    return list[0];
  }
  function indexed(list, title, dates) {
    const map = new Map();
    for (const [key, ...rest] of list) {
      require(key && !map.has(key) && (!dates || dates.has(key)), title + '编号或日期重复、缺失或越界 ' + key);
      map.set(key, rest);
    }
    return map;
  }
  function date(s) {
    return /^\d{4}-\d\d-\d\d$/.test(s) && Number.isFinite(Date.parse(s)) &&
      new Date(s).toISOString().slice(0, 10) === s;
  }
  function ledger(v, warn) {
    const cuts = rows(v.book, 10, '账本');
    require(cuts.length >= 2, '至少需要起点与期末两行账本');
    const [, account, version] = cuts[0];
    require(account && version, '账户或版本缺失');
    cuts.forEach(([d, acct, ver], i) => {
      require(date(d) && (!i || d > cuts[i-1][0]), '日期无效、重复或未升序 ' + d);
      require(acct === account && ver === version, d + ' 账户或封存版本冲突');
    });
    const positions = new Map(cuts.map(([d]) => [d, new Map()]));
    for (const [d, id, qty, price, rate, source, kind, div, split] of rows(v.marks, 9, '持仓')) {
      const map = positions.get(d);
      require(map && id && !map.has(id), d + ' 持仓日期越界、证券重复或缺失');
      const q = num(qty, '股数', 0), fx = num(rate, '汇率', 0), ratio = num(split, '拆股倍数', 0);
      require(q > 0 && fx > 0 && ratio > 0 && source, d + ' 持仓数量、汇率、拆股倍数须为正且来源必填');
      require(kind === '原价' || kind === '总回报', d + ' 未知价格口径');
      const dividend = num(div, '分红', 0);
      require(!(kind === '总回报' && dividend), d + ' 总回报价重复分红');
      require(kind === '原价', d + ' 账本估值需原价，不能用总回报价替代');
      map.set(id, {q, price: num(price, d + ' ' + id + ' 价格', 0), fx, source, ratio, div});
    }
    const dates = new Set(cuts.slice(1).map(r => r[0]));
    const costs = indexed(rows(v.costs, 5, '费用'), '费用', dates);
    const series = [];
    for (const [d, , , cash, recv, debt, reported, flow, timing, count] of cuts) {
      const prev = series.at(-1);
      const marks = positions.get(d);
      require(marks.size === num(count, '持仓条数', 0), d + ' 持仓覆盖不齐，收到 ' + marks.size + ' / ' + count);
      let market = 0;
      const sources = [];
      for (const [id, m] of marks) {
        market += m.q * m.price * m.fx;
        sources.push(id + ' × ' + m.q + ' @ ' + m.price + ' · ' + m.source + ' · 分红 ' + m.div);
        if (m.ratio !== 1) {
          const before = prev?.marks.get(id);
          require(before && Math.abs(before.q * m.ratio - m.q) < 1e-8, d + ' 拆股数量不守恒，需分离交易');
          sources.push('拆股 × ' + m.ratio + ' · 理论除权价 ' + fmt(before.price / m.ratio) +
            ' · 同汇率理论市值 ' + fmt(before.q * before.price * before.fx));
        }
      }
      const balance = num(cash, '现金'), other = num(recv, '应收', 0) - num(debt, '应付', 0);
      const nav = balance + market + other;
      require(nav > 0 && Number.isSafeInteger(Math.round(nav * 100)), d + ' 净资产非正或超出精度范围');
      const diff = nav - num(reported, '账面净值');
      require(Math.abs(diff) < 0.005, d + ' 复算净值 ' + fmt(nav) + ' 与账面差 ' + fmt(diff) + '，请先对账');
      const external = num(flow, '出入金');
      const cut = {d, nav, marks, balance, market, other, external, sources: sources.join('；') || '纯现金'};
      if (!prev) require(!external, '首行起点不能再计入出入金');
      else {
        require(!external || ['期初', '期末'].includes(timing), d + ' 现金流时点不明或在期中，请补充流前后截面');
        const capital = prev.nav + (timing === '期初' ? external : 0);
        require(capital > 0 && nav - (timing === '期末' ? external : 0) > 0, d + ' 现金流调整后本金或资产非正');
        cut.pnl = nav - prev.nav - external;
        cut.r = cut.pnl / capital;
        const fees = costs.get(d);
        if (fees && fees.every(Boolean)) {
          cut.fees = fees.map(x => num(x, d + ' 费用', 0));
          cut.fee = sum(cut.fees);
          cut.gross = (cut.pnl + cut.fee) / capital;
        } else warn(d + ' 必要费用缺失，净结果不完整，仅列账面变化');
      }
      series.push(cut);
    }
    return {series, account, version, dates};
  }
  function report(v, esc) {
    const warnings = [], output = [];
    const warn = msg => warnings.push(msg);
    const say = msg => output.push('<p>' + esc(msg) + '</p>');
    const table = (heads, records) => output.push('<div class="table-wrap"><table><thead><tr>' +
      heads.split(' ').map(x => '<th>' + x + '</th>').join('') + '</tr></thead><tbody>' +
      records.map(row => '<tr>' + row.map(x => '<td>' + esc(String(x)) + '</td>').join('') + '</tr>').join('') +
      '</tbody></table></div>');
    function check(label, fn) {
      try { fn(); } catch (e) { warn(label + ' · ' + e.message); }
    }
    const {series, account, version, dates} = ledger(v, warn);
    const first = series[0], end = series.at(-1), periods = series.slice(1);
    const returns = periods.map(p => p.r), n = periods.length;
    const pnl = sum(periods.map(p => p.pnl)), costs = sum(periods.map(p => p.fee));
    const full = Number.isFinite(costs);
    let wealth = 1, high = 1, peak = first.d, worst = 0, trough, start, recovery;
    for (const p of series) {
      if (p !== first) wealth *= 1 + p.r;
      require(Number.isFinite(wealth) && wealth > 0, p.d + ' 链式净值超出精度');
      p.wealth = wealth;
      if (wealth >= high - 1e-12) {
        if (trough && !recovery) recovery = p.d;
        high = Math.max(high, wealth);
        peak = p.d;
      }
      p.dd = wealth / high - 1;
      if (p.dd < worst - 1e-12) {
        worst = p.dd; start = peak; trough = p.d; recovery = null;
      }
    }
    const result = wealth - 1;
    say(account + ' · ' + version + ' · ' + first.d + ' 至 ' + end.d + ' · ' + n + ' 期 · USD');
    output.push('<div class="checks">' + [
      ['期末净资产', fmt(end.nav)], ['外部净入金', fmt(sum(series.map(p => p.external)))],
      ['账面损益', fmt(pnl)], [full ? '累计净收益' : '账面变化率', pct(result)], ['最大回撤', pct(worst)],
    ].map(([label, x]) => '<article>' + label + '<p><b>' + x + '</b></p></article>').join('') + '</div>');
    say(trough ? '峰值 ' + start + ' → 谷底 ' + trough + ' · ' + (recovery ? '恢复于 ' + recovery : '期末未恢复') : '观察期内无回撤');
    say('以起点财富 1 连乘各期收益。窗口前高点未知，未读取警戒配置。分红和成交偏差已反映在账面，不重复扣加。');
    table('日期 净资产 外部流量 损益 费用 费用前收益 账面收益 财富 回撤 估值与行动',
      series.map(p => [p.d, fmt(p.nav), fmt(p.external), p === first ? '—' : fmt(p.pnl), p === first ? '—' : fmt(p.fee),
        p === first ? '—' : pct(p.gross), p === first ? '—' : pct(p.r), p.wealth.toFixed(5), pct(p.dd), p.sources]));
    if (full) say('费用前损益 ' + fmt(pnl + costs) + ' − 显性费用 ' + fmt(costs) + ' = 净损益 ' + fmt(pnl) +
      ' · 毛收益 ' + pct(compound(periods.map(p => p.gross))) + '。' +
      ['佣金','税费','融资','其他'].map((x,i) => x + ' ' + fmt(sum(periods.map(p => p.fees[i])))).join('，'));
    const month = d => Number(d.slice(0,4)) * 12 + Number(d.slice(5,7));
    const regular = series.every((p,i) => (!i || month(p.d) === month(series[i-1].d) + 1) &&
      new Date(Date.parse(p.d) + 86400000).getUTCDate() === 1);
    say(full && regular && n >= 12 ? '按连续自然月末几何年化 ' + pct(wealth ** (12/n) - 1)
      : '不年化 · 需费用完整且至少连续 12 个自然月末区间。');
    say('每期样本波动 ' + (n > 1 && regular ? pct(sd(returns)) : '不可算，需同频多期'));

    check('复现', () => {
      const refs = v.refs ? single(v.refs, 6, '清单') : [];
      const missing = ['评分','目标','风控','成交','配置','撮合假设'].filter((x,i) => !refs[i]);
      if (missing.length) warn('局部评价 · 缺少' + missing.join('、') + '版本');
      else say('评分 / 目标 / 风控 / 成交 / 配置 / 撮合假设 · ' + refs.join(' / ') + '（仅手填，未验原件）');
    });
    check('基准', () => {
      const refs = indexed(rows(v.basis, 6, '基准条件'), '基准条件');
      const values = indexed(rows(v.bench, 3, '收益'), '基准', dates);
      require(full && values.size === n, '费用缺失或基准日期不齐，不可比');
      const records = periods.map(p => [p.d, pct(p.r)]);
      ['甲','乙'].forEach((id,i) => check('基准' + id, () => {
        const [name, currency, basis, pool, coverage] = refs.get(id) || [];
        require(name && currency === 'USD' && basis === '净总回报' && pool === '同池' && coverage === '完整',
          '不可比，请核对币种、净毛、历史池与退出价覆盖 ' + (refs.get(id) || []).join(' '));
        const b = periods.map(p => num(values.get(p.d)[i], p.d + ' 基准收益', -100) / 100);
        const active = returns.map((r,j) => r - b[j]), te = sd(active);
        const delta = result - compound(b);
        say(id + ' · ' + name + ' 累计 ' + pct(compound(b)) + ' · 累计偏差 ' + fmt(delta * 100) +
          ' 个百分点 · 单期跟踪误差 ' + (regular ? pct(te) : '频率不规则') + ' · 单期信息比率 ' +
          (regular && te > 1e-12 ? fmt(sum(active)/n/te) : '不可算（零波动、异频或样本不足）'));
        records.forEach((r,j) => { r[i + 2] = pct(active[j]); });
      }));
      table('日期 组合 甲主动收益 乙主动收益', records.map(r => [r[0], r[1], r[2] || '—', r[3] || '—']));
    });
    for (const key of ['parts','strategies']) if (v[key]) check('贡献', () => {
      const strategy = key === 'strategies';
      const groups = new Map();
      let cash = 0, market = 0;
      for (const [id, row] of indexed(rows(v[key], strategy ? 4 : 3, '贡献'), '贡献')) {
        if (strategy) { cash += num(row[0], '策略现金'); market += num(row[1], '策略市值'); }
        const group = strategy ? id : id === '现金' ? '现金' : row[0] || '未知行业';
        groups.set(group, (groups.get(group) || 0) + num(row.at(-1), '贡献'));
        if (!strategy) say(id + ' · ' + group + ' · ' + fmt(Number(row[1])));
      }
      if (strategy) say('策略合计与账户差 · 现金 ' + fmt(cash-end.balance) + '，持仓 ' + fmt(market-end.market) +
        '，净值 ' + fmt(cash+market-end.nav) + '（应收应付未分配）');
      const total = sum([...groups.values()]);
      say((strategy ? '策略' : '分类') + '贡献 · ' + [...groups].map(([k,x]) => k + ' ' + fmt(x)).join('，') +
        ' · 合计 ' + fmt(total) + (full ? ' − 共享费用 ' + fmt(costs) + ' + 未分配残差 ' + fmt(pnl + costs - total) + ' = 账面损益 ' + fmt(pnl)
          : ' · 费用缺失，残差待核'));
      if (full && Math.abs(pnl + costs - total) >= 0.005) warn((strategy ? '策略' : '分类') + '贡献存在未分配残差');
      if (strategy && [cash-end.balance,market-end.market,cash+market-end.nav].some(x => Math.abs(x) >= 0.005))
        warn('分账与账户存在差异，请核对现金、持仓及应收应付');
    });
    if (v.transfer) check('转股', () => {
      const [q,p,inflow,outflow] = single(v.transfer, 4, '转股').map(x => num(x,'转股',0));
      const value = q*p;
      require(Math.abs(inflow-value)<0.005 && Math.abs(outflow-value)<0.005,
        '双边现金不符，转出方差 ' + fmt(value-inflow) + '，接收方差 ' + fmt(value-outflow));
      say('转股双边各 ' + fmt(value) + '，内部现金抵消。');
    });
    if (v.fill) check('执行', () => {
      const [side,q,ref,arrival,price,fee] = single(v.fill, 6, '执行偏差');
      require(['买','卖'].includes(side), '方向填买或卖');
      const qty = num(q,'成交数量',0) * (side === '买' ? 1 : -1);
      const decision = num(ref,'决策价',0), trade = num(price,'成交价',0);
      require(qty && trade && decision, '成交数量与价格须为正');
      say('价格差成本 ' + fmt((trade-decision)*qty) + ' · 费用另列 ' + fmt(num(fee,'单笔费用',0)) +
        (arrival ? ' · 决策至到达 ' + fmt((num(arrival,'到达价',0)-decision)*qty) + ' · 到达至成交 ' + fmt((trade-Number(arrival))*qty)
          : ' · 缺到达报价，无法区分价差与延迟') + '。不重复扣减。');
    });
    if (v.factor) check('因子', () => {
      const [id,beta,ret] = single(v.factor,3,'因子');
      const contribution = num(beta,'暴露') * num(ret,'因子收益') / 100;
      say(id + ' 暴露 ' + beta + ' · 因子贡献 ' + pct(contribution) + ' · 残差 ' + pct(result-contribution) + '。未检验重叠与因果。');
    });
    if (v.review) check('假设', () => {
      const [idea,decision,feedback,fact,prior,usage] = single(v.review,6,'假设');
      require([decision,feedback].every(t => date(t.slice(0,10)) && /T.*(Z|[+-]\d\d:\d\d)$/.test(t) && Number.isFinite(Date.parse(t))), '需有效带时区时刻');
      say(idea + ' · ' + (prior === '事前' ? '事前记录待核' : '回顾性分析') +
        (Date.parse(feedback)>Date.parse(decision) ? ' · 决策时不可见，排除反馈' : ' · 当时可见') +
        ' · 事后事实' + (fact === '发生' ? '支持' : fact === '未发生' ? '不支持' : '证据不足') +
        ' · ' + (usage === '留出' ? '留出依据待核' : '仅探索，不能作为独立验证'));
    });
    if (v.stress) check('压力', () => {
      const [a,b,x] = single(v.stress,3,'压力');
      require(dates.has(a) && dates.has(b) && a<=b, '区间未对齐');
      const r = periods.filter(p => p.d>=a && p.d<=b).map(p => p.r);
      const stressed = r.map(y => y-num(x,'追加成本',0)/10000);
      require(full && stressed.every(y => y > -1), '成本不齐或压力后本金耗尽');
      say('事后探索 · ' + a + ' 至 ' + b + ' · 原收益 ' + pct(compound(r)) + ' · 每期追加 ' + x + ' 基点后 ' + pct(compound(stressed)));
    });
    return warnings.map(x => '<p class="warn">' + esc(x) + '</p>').join('') + output.join('');
  }
  checks.performance = (root, {esc}) => {
    const fields = groups.flatMap(([, list]) => list);
    const get = k => root.querySelector('[data-perf="' + k + '"]');
    const button = (k,label) => '<button type="button" class="btn small" data-perf="' + k + '">' + label + '</button>';
    root.innerHTML = '<section class="panel"><div class="panel-h"><h2>账本与绩效核对</h2><span class="badge warn">手填隔离 · 美元</span></div>' +
      '<p>可直接载入合成样例，再改数字重新核对。每行一条，逗号分列。只存在本页内存，刷新清空。</p><div class="row">' +
      Object.entries(examples).map(([k,[label]]) => button(k,label)).join('') + '</div>' +
      groups.map(([title,list],i) => '<details class="dt"' + (!i ? ' open' : '') + '><summary>' + title + '</summary><div class="grid2 even">' +
        list.map(([k,label,hint]) => '<label class="field">' + label + '<small class="hint">' + hint +
          '</small><textarea rows="3" autocomplete="off" spellcheck="false" data-perf="' + k + '"></textarea></label>').join('') +
        '</div></details>').join('') +
      '<div class="row">' + button('run','重新核对并保留截面') + button('clear','清空本页记录') +
      '<label class="field">读回历史核对<select data-perf="history"></select></label></div>' +
      '<p role="status" data-perf="status"></p><div data-perf="out"></div></section>';
    const history = get('history'), status = get('status'), out = get('out');
    const snapshots = [];
    let synthetic = false;
    function load(values) {
      for (const [k] of fields) get(k).value = values[k] || '';
    }
    function dirty() {
      history.value = '';
      out.innerHTML = '';
      status.textContent = '输入已修改，请重新核对。';
    }
    for (const [k] of fields) get(k).oninput = dirty;
    function run(label) {
      dirty();
      const values = Object.fromEntries(fields.map(([k]) => [k,get(k).value.trim()]));
      try {
        const html = report(values,esc);
        const time = new Date().toISOString();
        const name = 'V' + (snapshots.length+1) + ' · ' + label + ' · ' + time;
        snapshots.push({name, values, html, time, synthetic});
        history.innerHTML = '<option value="">当前输入</option>' + snapshots.map(({name},i) =>
          '<option value="' + i + '">' + esc(name) + '</option>').join('');
        history.value = String(snapshots.length-1);
        status.textContent = name + ' · 仅本页复算，未核实外部证据';
        out.innerHTML = html;
      } catch (e) {
        status.textContent = label + ' · ' + e.message + ' · 上次账本复算 ' + (snapshots.at(-1)?.time || '暂无');
      }
    }
    get('run').onclick = () => run(synthetic ? '合成样例编辑' : '手填');
    for (const [k,[label,values]] of Object.entries(examples))
      get(k).onclick = () => { synthetic = true; load(values); run('合成 · ' + label); };
    history.onchange = () => {
      if (!history.value) return dirty();
      const item = snapshots[Number(history.value)];
      synthetic = item.synthetic;
      load(item.values);
      out.innerHTML = item.html;
      status.textContent = '原截面 · ' + item.name;
    };
    get('clear').onclick = () => {
      snapshots.length = 0;
      synthetic = false;
      history.innerHTML = '';
      load({});
      dirty();
      status.textContent = '本页记录已清空。';
    };
  };
})();
