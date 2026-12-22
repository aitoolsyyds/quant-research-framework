;(() => {
  'use strict';
  const sections = window.PortalSections ??= {};
  const versions = [];
  const reviews = [];
  const scenarios = [];
  const original = '原公布', revision = '后来修订', parallel = '关系待核';
  const identity = [
    ['sid', '证券永久 ID'], ['series', '同一报告编号（各版共用）'],
    ['kind', '版本关系', [original, revision, parallel]], ['ref', '本版申报编号或来源地址'],
    ['published', '公布时间（UTC）', 'datetime-local'], ['available', '实际可用时间（UTC）', 'datetime-local'],
    ['location', '原文页码、段落或表名'], ['quote', '允许留存的原文摘录（可留空）', 'textarea']
  ];
  const basis = [
    ['Start', '期间起日', 'date'], ['End', '期间止日', 'date'],
    ['Period', '期间类型', ['单季', '累计', '全年']], ['Unit', '单位', ['元', '千元', '百万元', '万元', '亿元']],
    ['Currency', '币种（三字代码）'], ['Standard', '会计准则'],
    ['Basis', '列报口径', ['原报', '调整后']]
  ];
  const amounts = ['profit', 'revenue'].map((key, i) => {
    const label = i ? '收入' : '利润';
    return [[key, label + '金额'], ...basis.map(([suffix, name, type]) => [key + suffix, label + name, type])];
  });
  const comparison = [['stated', '原文列示利润率（%）'], ['oneOff', '同口径一次性净影响（带符号）']];
  const hypotheses = [
    ['expected', '预期与可观察结果', 'textarea'], ['counter', '反证或替代解释', 'textarea'],
    ['measure', '测量口径与单位'], ['threshold', '可验证目标'], ['verification', '核验资料位置'],
    ['owner', '到期复核人'], ['reviewDate', '计划复核日（UTC）', 'date'],
    ['failure', '失效条件与待核缺口', 'textarea'], ['from', '判断生效时间（UTC）', 'datetime-local'],
    ['until', '判断有效至（含当日，UTC）', 'date']
  ];
  const drivers = [
    ['modelAt', '假设与市场输入同一时点（UTC）', 'datetime-local'], ['scenario', '情景名称'],
    ['method', '预测方法', ['量价成本法']], ['origin', '驱动与假设来源'],
    ['year', '预测自然年'], ['currency', '预测币种（三字代码）'],
    ['volume', '销量（件）'], ['unitPrice', '单价（元/件）'], ['unitCost', '单位成本（元/件）'], ['fixed', '固定经营成本（元）']
  ];
  const market = [
    ['valuation', '估值方法', ['远期 EV/EBIT']], ['marketRef', '时点数据与倍数依据'],
    ['price', '时点价格（元/股）'], ['priceCurrency', '价格币种'],
    ['shares', '时点股数'], ['shareUnit', '股数单位', ['股', '万股', '百万股']],
    ['debt', '净债务（净现金填负数）'], ['debtCurrency', '净债务币种'],
    ['debtUnit', '净债务单位', basis.find(([key]) => key === 'Unit')[2]],
    ['debtBasis', '净债务口径与扣除项'], ['low', '低倍数'], ['base', '基准倍数'], ['high', '高倍数']
  ];
  const modelFields = [...drivers, ...market];
  const facts = [...identity, ...amounts.flat(), ...comparison];
  const audit = [['reviewer', '复核人'], ['reviewed', '复核时间（UTC）', 'datetime-local'],
    ['opinion', '复核意见、差异与未决事项', 'textarea']];

  function fields(items) {
    return items.map(([key, label, type = 'text']) => {
      const attrs = `data-f="${key}" autocomplete="off" spellcheck="false"`;
      const control = Array.isArray(type)
        ? `<select ${attrs}><option value="">请选择</option>${type.map(v => `<option>${v}</option>`).join('')}</select>`
        : type === 'textarea' ? `<textarea ${attrs} rows="2"></textarea>` : `<input ${attrs} type="${type}">`;
      return `<label class="field">${label}${control}</label>`;
    }).join('');
  }

  function valid(value, day = false) {
    const iso = day ? value + 'T00:00' : value;
    const date = new Date(iso + ':00Z');
    return Number.isFinite(date.getTime()) && date.toISOString().slice(0, 16) === iso;
  }

  // Fixed point input, six decimal places. Round only the displayed percentage to four places.
  function decimal(value) {
    if (!/^[+-]?\d{1,24}(\.\d{1,6})?$/.test(value)) return null;
    const [integer, fraction = ''] = value.split('.');
    return BigInt(integer + fraction.padEnd(6, '0'));
  }

  function formatted(n, digits) {
    const s = (n < 0n ? -n : n).toString().padStart(digits + 1, '0');
    const fraction = s.slice(-digits).replace(/0+$/, '');
    return (n < 0n ? '-' : '') + s.slice(0, -digits) + (fraction ? '.' + fraction : '');
  }

  function ratio(n, d) {
    const abs = x => x < 0n ? -x : x;
    const rounded = (abs(n) * 10000n + abs(d) / 2n) / abs(d);
    return formatted((n < 0n) !== (d < 0n) ? -rounded : rounded, 4);
  }

  const percent = (n, d) => ratio(100n * n, d);

  function study(v, at) {
    const required = ['expected','measure','threshold','verification','failure','owner','from','until','reviewDate'];
    const missing = hypotheses.filter(([k]) => required.includes(k) && !v[k]).map(([, label]) => label);
    if (missing.length) return '不可检验，缺少' + missing.join('、');
    if (!valid(v.from) || !valid(v.until, true) || !valid(v.reviewDate, true) ||
        v.from.slice(0,10) > v.until || v.reviewDate < v.until) return '不可检验，核对生效、到期与复核顺序';
    if (at < v.from) return '尚未开始';
    return at.slice(0,10) <= v.until ? '观察 · 等待可验证结果' : '已到期 · 待人工复核';
  }

  const scale = {元:1n, 千元:1000n, 万元:10000n, 百万元:1000000n, 亿元:100000000n};
  const shareScale = {股:1n, 万股:10000n, 百万股:1000000n};
  const unit = 1000000n;

  function forecast(v, m) {
    if (!v) return '请选择已留存的手填财报。';
    if (!valid(m.modelAt) || m.modelAt < v.available) return '情景时点不得早于财报可用时间。';
    if (m.method !== '量价成本法') return '缺配置，请选择量价成本法。';
    if (!m.scenario || !m.origin) return '请填写情景名称和驱动来源。';
    if (!/^\d{4}$/.test(m.year) || m.year + '-01-01' <= v.profitEnd ||
        m.year + '-12-31' <= m.modelAt.slice(0,10)) return '预测年须在报告期之后且尚未结束。';
    if (!/^[A-Z]{3}$/.test(m.currency) || m.currency !== v.profitCurrency || m.currency !== v.revenueCurrency)
      return '币种缺失或不符，不生成预测。';
    if (!Object.hasOwn(scale, v.profitUnit) || !valid(v.profitEnd, true) || !valid(v.profitStart, true) ||
        v.profitStart > v.profitEnd || v.profitEnd > v.published.slice(0,10) ||
        basis.some(([s]) => !v['profit'+s] || v['profit'+s] !== v['revenue'+s]) ||
        decimal(v.profit) == null || !(decimal(v.revenue) > 0n)) return '财报金额、期间、单位或口径不完整或不一致。';
    const inputs = [m.volume,m.unitPrice,m.unitCost,m.fixed].map(decimal);
    if (inputs.some(n => n == null || n < 0n)) return '缺关键驱动或金额无效，请填写非负销量、单价、单位成本及固定成本。';
    const [volume, price, cost, fixed] = inputs;
    // Products of two six-place inputs keep twelve places until display.
    const revenue = volume * price, expenses = volume * cost + fixed * unit;
    const ebit = revenue - expenses;
    const amount = n => formatted(n, 12);
    return {output: `${m.year} 年 · ${m.currency} 元 · 收入 ${m.volume} × ${m.unitPrice} = ${amount(revenue)}，经营成本 ${amount(expenses)}，预测 EBIT ${amount(ebit)}。销量每增加 1 件，收入变化 ${m.unitPrice}，EBIT 变化 ${formatted(price-cost,6)}。 ` +
      valuation(v, m, ebit)};
  }

  function valuation(v, m, ebit) {
    const reject = reason => '估值不可用 · ' + reason;
    if (m.valuation !== '远期 EV/EBIT') return reject('未配置适用方法。');
    if (v.profitPeriod !== '全年' || v.profitBasis !== '原报' ||
        v.profitStart.slice(5) !== '01-01' || v.profitEnd !== v.profitStart.slice(0,4) + '-12-31')
      return reject('仅支持完整自然年原报经营利润。');
    const gain = decimal(v.oneOff);
    if (gain == null) return reject('一次性经营影响缺失或无效，无影响请明确填 0。');
    if (ebit <= 0n) return reject('预测 EBIT 须为正。');
    if (m.currency !== m.priceCurrency || m.currency !== m.debtCurrency) return reject('价格或净债务币种缺失或不符。');
    if (!m.marketRef || !m.debtBasis || !Object.hasOwn(scale,m.debtUnit) || !Object.hasOwn(shareScale,m.shareUnit))
      return reject('缺时点依据、净债务口径或单位。');
    const [price, count, net, low, base, high] = [m.price,m.shares,m.debt,m.low,m.base,m.high].map(decimal);
    if (net == null || !(price > 0n && count > 0n && low > 0n && base >= low && high >= base))
      return reject('请核对净债务、正价格、正股数和由低到高的正倍数。');
    const shares = count * shareScale[m.shareUnit], debt = net * scale[m.debtUnit];
    const ev = price * shares + debt * unit;
    if (ev <= 0n || low * ebit < debt * unit * unit) return reject('企业价值非正或低情景权益为负。');
    const recurring = (decimal(v.profit) - gain) * scale[v.profitUnit];
    const perShare = [low,base,high].map(x => ratio(x * ebit - debt * unit * unit, shares * unit * unit));
    return `正常化经营利润（原报减一次性影响）${formatted(recurring,6)}。每股估值（预测 EBIT × 倍数 − 净债务）÷ 股数，低 / 基准 / 高 ${perShare.join(' / ')} ${m.currency}。按基准倍数，价格隐含 EBIT ${ratio(ev,base*unit)}，隐含减预测 ${ratio(ev*unit-ebit*base,base*unit*unit)}，隐含减历史持续利润 ${ratio(ev-recurring*base,base*unit)}。倍数提高 1 倍，每股变化 ${ratio(ebit,shares*unit)}。`;
  }

  function arithmetic(v) {
    if (!v.profit || !v.revenue) return '金额未填齐，未复算。';
    const wrong = basis.filter(([suffix]) => !v['profit' + suffix] ||
      v['profit' + suffix] !== v['revenue' + suffix]).map(([, label]) => label);
    if (wrong.length) return '口径缺失或不一致，未复算 · ' + wrong.join('、');
    if (!valid(v.published)) return '请先填入公布时间，以核对财报期间。';
    if (!valid(v.profitStart, true) || !valid(v.profitEnd, true) || v.profitStart > v.profitEnd ||
        v.profitEnd > v.published.slice(0, 10)) return '财报期间无效或晚于公布日，未复算。';
    if (!/^[A-Z]{3}$/.test(v.profitCurrency)) return '请核对币种代码，未复算。';
    const p = decimal(v.profit), r = decimal(v.revenue);
    if (p == null || r == null) return '金额格式无效，未复算。';
    if (!r) return '收入为零，利润率不可算。';
    const lines = [`利润率 = ${v.profit} ÷ ${v.revenue} × 100% = ${percent(p, r)}%`];
    if (v.stated) {
      const stated = decimal(v.stated);
      if (stated == null) lines.push('原文利润率格式无效，无法比较。');
      else {
        const delta = p * 100000000n - stated * r;
        const diff = percent(delta, r * 100000000n);
        lines.push(delta === 0n ? '与手填列示值算术相同' :
          '与列示值有差异 · 复算减列示 ' + (diff === '0' ? '不足 0.0001' : diff) + ' 个百分点');
      }
    } else lines.push('未提供原文利润率，无法比较。');
    if (v.oneOff) {
      const effect = decimal(v.oneOff);
      if (effect == null) lines.push('一次性净影响格式无效，未调整。');
      else if (v.profitBasis !== '原报') lines.push('已是调整后口径，不重复扣除。');
      else lines.push(`剔除后利润 = ${v.profit} − (${v.oneOff}) = ${formatted(p - effect, 6)}，利润率 ${percent(p - effect, r)}%`);
    }
    return lines.join(' · ');
  }

  async function digest(entry) {
    if (!window.crypto?.subtle) return '';
    const bytes = new TextEncoder().encode(JSON.stringify(entry));
    const hash = await window.crypto.subtle.digest('SHA-256', bytes);
    return Array.from(new Uint8Array(hash), n => n.toString(16).padStart(2, '0')).join('');
  }

  sections.filings = (root, {esc}) => {
    root.innerHTML = `<div class="panel">
      <div class="panel-h"><h2>原文版本与财报核对</h2><span class="badge warn">手填 · 未核实</span></div>
      <p class="muted">仅在本页内存留存，刷新清空。不获取原文、不评分、不写正式记录。所有时间按 UTC 填写。</p>
      <div class="row">${fields([['asof', '查看截至时间（留空列出全部）', 'datetime-local']])}
        <button type="button" class="btn small" data-f="clear">查看全部</button></div>
      <p data-f="notice" role="status"></p>
      <div data-f="editor">
        <details open><summary>登记原文或修订</summary>
          <p class="muted">同一证券和报告编号共用版本链。修订接在上一明确版本之后，关系不确定时并列保留。</p>
          <div class="grid2 even">${fields(identity)}</div>
          <details><summary>利润率独立算术复核</summary>
            <p class="muted">分别录入两项口径。金额及百分数用十进制，最多 24 位整数、6 位小数。结果最多显示 4 位小数。</p>
            <div class="grid2 even">${amounts.map(group => `<div>${fields(group)}</div>`).join('')}</div>
            <div class="grid2 even">${fields(comparison)}</div>
            <button type="button" class="btn small" data-f="check">核对手填算式</button>
            <p role="status" data-f="result"></p>
          </details>
          <details><summary>预期、反证与有效期</summary><div class="grid2 even">${fields(hypotheses)}</div>
            <button type="button" class="btn small" data-f="study">按当前 UTC 核对期限</button>
            <p role="status" data-f="studyResult"></p></details>
          <button type="button" class="btn primary" data-f="save">留存本版</button>
        </details>
        <details><summary>盈利预测与正常化估值 · 手填情景</summary>
          <p class="muted">先留存财报，再选择对应版本。利润须为经营利润（EBIT），一次性影响填同口径金额。仅支持自然年、同币种，不换汇。价格、股数与净债务须对应同一时点。</p>
          <label class="field">财报版本<select data-f="anchor" autocomplete="off"></select></label>
          <div class="grid2 even">${fields(drivers)}</div>
          <details><summary>估值输入与敏感性</summary><div class="grid2 even">${fields(market)}</div></details>
          <div class="row"><button type="button" class="btn small" data-f="preview">核对情景</button>
            <button type="button" class="btn primary" data-f="keep">留存情景新版本</button></div>
          <p role="status" data-f="projection"></p>
        </details>
        <details><summary>追加人工复核记录</summary>
          <label class="field">所核版本<select data-f="target" autocomplete="off"></select></label>
          <div class="grid2 even">${fields(audit)}</div>
          <button type="button" class="btn small" data-f="append">留存复核意见</button>
        </details>
      </div>
      <div data-f="history"></div></div>`;
    const el = key => root.querySelector(`[data-f="${key}"]`);
    const read = items => Object.fromEntries(items.map(([key]) => {
      const value = el(key).value;
      return [key, key === 'quote' ? value : value.trim()];
    }));
    const say = message => { el('notice').textContent = message; };
    const label = v => `#${v.id} · ${v.sid} · ${v.series} · ${v.kind} · ${v.available} UTC`;
    function describe(items, entry, previous) {
      const rows = items.filter(([key]) => previous ? entry[key] !== previous[key] : entry[key]);
      return rows.map(([key, name]) => `<dt>${name}</dt><dd>${previous ? esc(previous[key] || '未填') + ' → ' : ''}${esc(entry[key] || '未填')}</dd>`).join('');
    }
    function render() {
      const asof = el('asof').value;
      const history = el('history');
      const invalid = el('asof').validity?.badInput || (asof && !valid(asof));
      el('editor').hidden = Boolean(asof || invalid);
      if (invalid) {
        history.textContent = '请填写有效的 UTC 截止时间。';
        return;
      }
      const visible = versions.filter(v => !asof || v.available <= asof);
      const planVisible = v => v.from && (!asof || v.from <= asof);
      const replaced = new Set(visible.map(v => v.parent));
      el('target').innerHTML = '<option value="">选择要复核的版本</option>' +
        visible.map(v => `<option value="${v.id}">${esc(label(v))}</option>`).join('');
      const anchor = el('anchor').value;
      el('anchor').innerHTML = el('target').innerHTML;
      el('anchor').value = visible.some(v => String(v.id) === anchor) ? anchor : '';
      if (el('anchor').value !== anchor) el('projection').textContent = '';
      history.innerHTML = visible.map(v => {
        const previous = versions.find(p => p.id === v.parent);
        const state = v.kind === parallel ? '并列待核，不替代原版' : replaced.has(v.id) ? '已有可见修订' : '所列最新明确版本';
        const notes = reviews.filter(r => r.id === v.id && (!asof || r.reviewed <= asof));
        const showPlan = planVisible(v);
        const compare = previous && showPlan && planVisible(previous) ? [...facts, ...hypotheses] : facts;
        const changes = previous && describe(compare, v, previous);
        const models = scenarios.filter(m => m.id === v.id && (!asof || m.modelAt <= asof));
        return `<details open><summary>${esc(label(v))} · ${state}</summary>
          <dl class="kv">${describe(facts, v)}</dl>
          ${v.quote.trim() ? '' : '<p class="badge warn">未附原文，仅有定位信息</p>'}
          <p class="muted">手填证据字段 SHA-256 · <code>${v.sha || '摘要不可用'}</code></p>
          <p>${esc(arithmetic(v))}</p>
          ${previous ? `<h3>相对 #${previous.id} 的修订差异</h3><dl class="kv">${changes}</dl>` : ''}
          ${showPlan ? `<h3>个人预期${asof && asof.slice(0,10) > v.until ? ' · 已过有效期' : ''}</h3>
            <p>${esc(study(v, asof || new Date().toISOString().slice(0,16)))}</p>
            <dl class="kv">${describe(hypotheses, v)}</dl>
            ${!v.counter ? '<p>反证缺失，待补。</p>' : ''}` : '<p>未列出有效期内可见的判断。</p>'}
          ${models.map(m => {
            const prior = models.find(other => other.number === m.parent);
            return `<details open><summary>情景 #${m.number} · ${esc(m.scenario)} · ${esc(m.modelAt)} UTC</summary>
              <p>${esc(m.output)}</p>
              <details><summary>全部手填假设</summary><dl class="kv">${describe(modelFields,m)}</dl></details>
              ${prior ? `<h4>相对情景 #${prior.number} 的变化</h4><dl class="kv">${describe(modelFields,m,prior)}</dl>` : ''}
              </details>`;
          }).join('')}
          <h3>人工复核记录（${notes.length}）</h3>
          ${notes.map(r => `<dl class="kv">${describe(audit, r)}</dl>`).join('')}
        </details>`;
      }).join('') || '<p class="muted">所选时点暂无可见的手填版本。</p>';
    }
    el('asof').oninput = () => { say(''); render(); };
    el('clear').onclick = () => { el('asof').value = ''; say(''); render(); };
    el('editor').oninput = () => {
      for (const key of ['result','studyResult','projection']) el(key).textContent = '';
      say('');
    };
    el('study').onclick = () => {
      el('studyResult').textContent = study(read(hypotheses), new Date().toISOString().slice(0,16));
    };
    function project(keep) {
      if (el('editor').hidden) return;
      const v = versions.find(row => row.id === Number(el('anchor').value));
      const m = read(modelFields);
      const result = el('projection');
      const response = forecast(v, m);
      const output = response.output;
      result.textContent = output || response;
      if (!keep || !output) return;
      const prior = scenarios.findLast(s => s.id === v.id && s.scenario === m.scenario);
      if (prior && m.modelAt < prior.modelAt) {
        result.textContent = '新版本时点不能早于同名情景的上一版。';
        return;
      }
      if (prior && modelFields.every(([k]) => prior[k] === m[k])) {
        result.textContent = '手填假设未变，已保留原版。';
        return;
      }
      const number = scenarios.length + 1;
      scenarios.push({...m, id:v.id, number, parent:prior?.number, output});
      const reviewTarget = el('target').value;
      render();
      el('target').value = reviewTarget;
      result.textContent = `已留存情景 #${number} · ${output}`;
    }
    el('preview').onclick = () => project(false);
    el('keep').onclick = () => project(true);
    el('check').onclick = () => { el('result').textContent = arithmetic(read(facts)); };
    el('save').onclick = async () => {
      if (el('editor').hidden || el('save').disabled) return;
      const entry = read(facts);
      const plan = read(hypotheses);
      const {sid, series, kind, ref, location, published, available} = entry;
      if (!sid || !series || !ref || !location || ![original, revision, parallel].includes(kind))
        return say('请补齐永久 ID、报告编号、版本关系、来源及原文位置。');
      if (!valid(published) || !valid(available) || available < published)
        return say('请核对公布与实际可用时间，可用时间不得早于公布。');
      if (Object.values(plan).some(Boolean) && (!valid(plan.from) || !valid(plan.until, true) ||
          plan.from < available || plan.until < plan.from.slice(0, 10)))
        return say('判断生效不得早于证据可用时间，有效期不得倒置。');
      const latest = () => versions.findLast(v => v.sid === sid && v.series === series && v.kind !== parallel);
      const previous = latest();
      if (kind === original && previous) return say('原公布已留存。请登记修订或并列待核版本。');
      if (kind === revision && (!previous || published < previous.published || available <= previous.available))
        return say('修订须有原公布，且公布不早于上一版、可用时间晚于上一版。关系不清时请并列待核。');
      el('save').disabled = true;
      try {
        const sha = await digest(entry).catch(() => '');
        if (kind !== parallel && latest() !== previous) return say('版本链已更新，请重新核对上一版。');
        versions.push({...entry, ...plan, sha, id:versions.length+1, parent:kind === revision ? previous.id : null});
        render();
        if (!el('asof').value) say('已留存手填版本，仅供核对。' + (sha ? '' : '未能生成摘要。'));
      } finally {
        el('save').disabled = false;
      }
    };
    el('append').onclick = () => {
      if (el('editor').hidden) return;
      const v = versions.find(x => x.id === Number(el('target').value));
      const note = read(audit);
      if (!v || !note.reviewer || !note.opinion || !valid(note.reviewed) || note.reviewed < v.available)
        return say('请选择版本，填写复核人、意见和不早于该版可用时间的复核时间。');
      reviews.push({...note, id:v.id});
      el('opinion').value = '';
      render();
      say(`意见已附在 #${v.id}，仅保留于本页。`);
    };
    render();
  };
})();
