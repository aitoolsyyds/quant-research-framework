;(() => {
  'use strict';
  const sections = window.PortalSections ??= {};
  const memory = '仅在本页内存保留，重新挂载或刷新后清空。';
  const button = (key, title, style = 'small') =>
    `<button type="button" class="btn ${style}" data-study="${key}">${title}</button>`;
  const select = (root, key) => root.querySelector(`[data-study="${key}"]`);

  // Field definitions contain only local labels and choices. Entered values stay out of attributes.
  function field([key, label, kind = 'text']) {
    const attrs = `data-study="${key}" autocomplete="off"`;
    const control = Array.isArray(kind)
      ? `<select ${attrs}><option value="">请选择</option>${kind.map(x => `<option>${x}</option>`).join('')}</select>`
      : `<input ${attrs} maxlength="400" type="${kind === 'decimal' ? 'text' : kind}"${kind === 'decimal' ? ' inputmode="decimal"' : ''}>`;
    return `<label class="field">${label}${control}</label>`;
  }

  function read(root, fields) {
    return Object.fromEntries(fields.map(([key]) => [key, select(root, key).value.trim()]));
  }

  function table(headings, rows, esc) {
    const cells = rows.map(row => `<tr>${row.map(x => `<td>${esc(x)}</td>`).join('')}</tr>`);
    return `<div class="table-wrap"><table><thead><tr>${headings.map(h => `<th>${h}</th>`).join('')}</tr></thead>
      <tbody>${cells.join('')}</tbody></table></div>`;
  }

  function editor(root, {esc}, {title, note, fields, action, validate, optional = [], paused = false, review}) {
    const versions = [];
    const allFields = fields.concat(review?.fields ?? []);
    root.innerHTML = `<section class="panel">
      <div class="panel-h"><h2>${title}</h2><span class="badge warn">草案 · 未生效</span></div>
      <p class="muted">${note}</p>
      <div class="grid2" data-study="inputs">${fields.map(field).join('')}</div>
      ${review?.inputs ?? ''}
      <p class="muted">${memory}</p>
      <div class="row">${button('save', action, 'primary')}${button('compare', '核对差异')}
        ${paused ? '<button type="button" class="btn small" disabled>实验运行已暂停</button>' : ''}</div>
      <p role="status" data-study="notice"></p></section>
      <section class="panel"><div class="panel-h"><h2>版本核对</h2>
        <div class="row"><label class="field">对照草案<select autocomplete="off" data-study="base" disabled><option>暂无版本</option></select></label>
        <label class="field">比较对象<select autocomplete="off" data-study="target" disabled><option value="">当前输入</option></select></label></div></div>
        <div data-study="diff"></div></section>${review?.panel ?? ''}`;

    const base = select(root, 'base');
    const target = select(root, 'target');
    const notice = select(root, 'notice');
    const diff = select(root, 'diff');
    function resetComparison() {
      notice.textContent = '';
      target.value = '';
      diff.textContent = versions.length ? '内容已修改，请重新核对差异。' : '先记录一版草案，再修改字段并核对差异。';
    }
    function compare() {
      const prior = versions[Number(base.value)];
      if (!prior) return resetComparison();
      const editing = target.value === '';
      const current = editing ? read(root, allFields) : versions[Number(target.value)];
      const changed = allFields.filter(([key]) => prior[key] !== current[key]);
      const rows = (changed.length ? changed : allFields).map(([key, label]) =>
        [label, prior[key] || '未填', current[key] || '未填']);
      diff.innerHTML = `<p>${changed.length ? `${changed.length} 项差异` : '内容相同 · 展开全部字段'}</p>` +
        table(['字段', `草案 V${Number(base.value) + 1}`, editing ? '当前输入' : `草案 V${Number(target.value) + 1}`], rows, esc);
    }
    resetComparison();
    const inputs = select(root, 'inputs');
    inputs.oninput = inputs.onchange = resetComparison;
    const onVersion = review?.mount(root, versions, esc, resetComparison);
    base.onchange = target.onchange = compare;
    select(root, 'compare').onclick = compare;
    select(root, 'save').onclick = () => {
      const values = read(root, allFields);
      const missing = fields.filter(([key]) => !values[key] && !optional.includes(key));
      const error = missing.length ? '请补充' + missing.map(([, label]) => label).join('、') : validate(values);
      if (error) {
        notice.textContent = error;
        return;
      }
      const same = versions.findIndex(v => allFields.every(([key]) => v[key] === values[key]));
      if (same >= 0) {
        notice.textContent = `内容与 V${same + 1} 相同，未重复记录。`;
      } else {
        const previous = base.value;
        versions.push(Object.freeze(values));
        base.disabled = target.disabled = false;
        const options = versions.map((_, i) => `<option value="${i}">V${i + 1}</option>`).join('');
        base.innerHTML = options;
        target.innerHTML = '<option value="">当前输入</option>' + options;
        base.value = versions.length === 1 ? '0' : previous;
        onVersion?.();
        notice.textContent = `已在本页记录草案 V${versions.length}。未提交或执行。`;
      }
      target.value = '';
      compare();
    };
  }

  const actions = ['拒绝新增', '暂停新增并人工复核'];
  const decimal = /^\d{1,14}(?:\.\d{1,6})?$/;
  sections.personal = (root, ctx) => editor(root, ctx, {
    title: '资金与风险配置', action: '记录配置版本',
    note: '按范围分别记录。未读取账户或生效配置，版本差异只比较手工输入。',
    fields: [
      ['scope', '配置范围', ['账户', '中长期价值', '短期机会', '合并组合']],
      ['currency', '计划币种', 'USD AUD CNY HKD EUR GBP JPY CAD CHF SGD NZD'.split(' ')],
      ['budget', '计划资金', 'decimal'], ['preference', '风险偏好'],
      ['quantity', '单笔数量上限', 'decimal'], ['positions', '最多持仓数', 'decimal'],
      ['single', '单标的占净值上限（%）', 'decimal'], ['gross', '总敞口上限（%）', 'decimal'],
      ['drawdown', '最大回撤阈值（%）', 'decimal'], ['expires', '失效时间（本地，可选）', 'datetime-local'],
      ['limitAction', '超限动作', actions], ['drawdownAction', '回撤动作', actions],
    ],
    optional: ['expires'],
    validate(v) {
      if (!decimal.test(v.budget) || Number(v.budget) <= 0) return '计划资金须为正数，最多 6 位小数。';
      if (!decimal.test(v.quantity) || !/^\d{1,6}$/.test(v.positions)) return '请核对单笔数量和持仓数，持仓数须为非负整数。';
      if (![v.single, v.gross, v.drawdown].every(x => decimal.test(x) && Number(x) <= 100))
        return '无杠杆草案的各项百分比须在 0 到 100 之间。';
      if (v.expires && !(Date.parse(v.expires) > Date.now())) return '失效时间已过或无效，请重新确认。';
    },
  });

  sections.evolution = (root, ctx) => editor(root, ctx, {
    title: '失败复盘与采用评审', action: '记录评审草案',
    note: '记录可被推翻的解释和验证办法。独立证据由人工填写，尚未核验，评审意见不会变更策略。',
    fields: [
      ['source', '原方案版本或记录编号'], ['failure', '失败表现与证据'],
      ['hypothesis', '可能原因与待验假设'], ['refute', '什么结果会推翻假设'],
      ['control', '对照方案'], ['change', '实验方案（只改一项）'],
      ['criterion', '评判标准与成本口径'], ['evidence', '独立验证记录与局限（可选）'],
      ['review', '采用建议', ['暂缓，补充证据', '建议不采用', '建议提交采用复核']], ['reason', '理由与后续复核条件'],
    ],
    optional: ['evidence'],
    validate(v) {
      if (v.control === v.change) return '实验方案和对照相同，请写明改变的一项。';
      if (v.review === '建议提交采用复核' && !v.evidence) return '缺少独立验证记录，请先补证或暂缓。';
    },
  });

  const costFields = [['fees', '手续费'], ['spread', '价差'], ['slippage', '滑点'], ['impact', '市场冲击']];
  const basis = [
    ['hypothesis', '假设'], ['version', '数据与方法版本'], ['period', '样本期'], ['pool', '股票池'],
    ['horizon', '观察期限'], ['clock', '时点'], ['benchmark', '基准'], ['control', '固定条件'],
    ['criterion', '评价标准'], ['forward', '保留样本编号与计划'], ['riskRule', '风险条件'],
    ['sources', '可见数据清单与截止时间'], ['resources', '工具、提示词、配置与资源版本'],
  ];
  const answers = ['接受', '拒绝'];
  const reviewFields = [
    ...costFields.map(([k, label]) => [k, label + '（基点）', 'decimal']),
    ...basis.slice(-3), ['rule', '策略代码与模型版本'], ['ref', '人工样例结果编号'],
    ['normal', '正常样本 · 资料齐全', answers], ['bad', '坏样本 · 缺失来源', answers],
    ['disputed', '争议样本 · 来源冲突', [...answers, '待审']],
    ['reason', '判断依据、分歧或失败原因'],
  ];
  const challengeFields = [
    ['usage', '保留样本使用情况', ['未用于调参', '用于调参', '不确定']],
    ['calculation', '人工复核计算', ['正确', '错误', '未核实']],
    ['selection', '选股效果增量（基点）'], ['net', '扣费后增量（基点）'], ['risk', '风险增量（基点）'],
  ];

  // Compare decimal inputs exactly, including explicit zeros and equivalent trailing zeros.
  function units(value) {
    const [whole, fraction = ''] = value.split('.');
    return BigInt(whole + fraction.padEnd(6, '0'));
  }
  function gaps(v, fixed) {
    const errors = [];
    const missing = reviewFields.filter(([key]) => !v[key]).map(([, label]) => label);
    if (!v.forward) missing.push('保留样本编号与计划');
    if (missing.length) errors.push('缺少' + missing.join('、'));
    const invalid = costFields.filter(([k]) => v[k] && !decimal.test(v[k]));
    if (invalid.length) errors.push(invalid.map(([, label]) => label).join('、') + '须为非负数');
    if (costFields.every(([k]) => decimal.test(v[k]))) {
      if (costFields.reduce((sum, [k]) => sum + units(v[k]), 0n) !== units(v.cost))
        errors.push('成本分项之和与总额不符');
      if (fixed) for (const [k, label] of costFields)
        if (units(v[k]) !== units(fixed[k])) errors.push(label + '不同');
    }
    if (fixed) {
      for (const [key, label] of basis) if (fixed[key] !== v[key]) errors.push(label + '不同');
      if (fixed.ref === v.ref) errors.push('结果编号重复');
      if (['rule', 'method', 'size', 'weight'].every(k => fixed[k] === v[k])) errors.push('候选规则未变化');
    }
    return errors;
  }
  const score = v => Number(v.normal === '接受') + Number(v.bad === '拒绝');

  function recommendation(v) {
    if (v.calculation === '错误') return '拒绝 · 计算错误';
    if (v.selection !== '' && Number(v.selection) <= 0) return '拒绝 · 选股未改善';
    if (v.net !== '' && Number(v.net) <= 0) return '拒绝 · 扣费后未改善';
    if (v.risk !== '' && Number(v.risk) > 0) return '拒绝 · 风险上升';
    if (score(v) < 2) return '拒绝 · 已知样本误判';
    if (v.usage !== '未用于调参' || v.calculation !== '正确' || !v.selection || !v.net || !v.risk)
      return '继续测试 · 独立性或增量证据不足';
    return '保留供人工复核 · 未采用';
  }

  const experimentReview = {
    fields: [...reviewFields, ...challengeFields],
    inputs: `<details data-study="reviewInputs"><summary>配对核对 · 成本、样本与人工结果</summary>
      <p>仅冻结方案可以留空。要比较，请逐项填基点，无成本填 0。以相同数据清单、股票池、时段、资源及风险口径为准。</p>
      <div class="grid2">${reviewFields.map(field).join('')}</div>
      <h3>挑战者 · 手填相对固定基线的差值</h3>
      <p class="muted">基线无需填本组。样例判据为已知样本全对、选股和扣费后均改善、风险不增加。调参后取消该样本的独立资格。</p>
      <div class="grid2">${challengeFields.map(field).join('')}</div></details>`,
    panel: `<section class="panel"><div class="panel-h"><h2>固定基线与尝试清单</h2>
        <span class="badge warn">人工样例 · 不运行、不采用</span></div>
      <p>先冻结草案，在上方选择对照草案并固定，再修改规则、结果编号与判断后冻结候选。只核对已冻结版本。</p>
      <p>固定参考答案为正常接受、缺来源拒绝。争议样本单列待审，不计入正确率。</p>
      <div class="row">${button('lock', '固定对照草案')}<span data-study="fixed">尚未固定</span>
        <label class="field">挑战者<select data-study="challenger" disabled></select></label>
        ${button('pair', '记录尝试', 'primary')}</div>
      <p role="status" data-study="result"></p><div data-study="attempts"></div></section>`,
    mount(root, versions, esc, reset) {
      const get = key => select(root, key);
      const target = get('challenger');
      const message = get('result');
      const attempts = [];
      let fixed, index, firstCandidate, tuned = false;
      function choices() {
        if (!fixed || versions.length === firstCandidate) return;
        target.disabled = false;
        target.innerHTML = versions.slice(firstCandidate).map((_, i) =>
          `<option value="${firstCandidate + i}">V${firstCandidate + i + 1}</option>`).join('');
        target.value = String(versions.length - 1);
        message.textContent = '已选最新冻结版本，请核对后记录。';
      }
      target.onchange = () => { message.textContent = ''; };
      get('reviewInputs').oninput = get('reviewInputs').onchange = reset;
      get('lock').onclick = () => {
        if (fixed) return;
        index = Number(get('base').value);
        const v = versions[index];
        if (!v) return void (message.textContent = '请先冻结基线草案。');
        const errors = gaps(v);
        if (errors.length) return void (message.textContent = '无法固定 · ' + errors.join('；'));
        fixed = v;
        tuned = v.usage === '用于调参';
        firstCandidate = versions.length;
        get('lock').disabled = true;
        get('fixed').textContent = `固定 V${index + 1} · ${v.ref} · 正确 ${score(v)}/2 · 争议${v.disputed}（待审） · ${v.reason}`;
        message.textContent = '基线已固定。请另冻一版候选，再记录尝试。';
      };
      get('pair').onclick = () => {
        const n = Number(target.value);
        const v = versions[n];
        if (!fixed || !v || n < firstCandidate) return void (message.textContent = '请固定基线后冻结候选。');
        if (attempts.some(a => a.n === n)) return void (message.textContent = '此版本已有尝试，请另冻一版。');
        const errors = gaps(v, fixed);
        if (attempts.some(a => a.v.ref && a.v.ref === v.ref)) errors.push('结果编号已用于其他尝试');
        if (v.usage === '用于调参' && v.forward === fixed.forward) tuned = true;
        attempts.push({v, n, errors});
        const rows = attempts.map(({v, n, errors}, i) => {
          const comparable = !errors.length;
          const outcome = recommendation(v);
          const decision = tuned
            ? (outcome.startsWith('拒绝') ? outcome + ' · ' : '') + '取消独立验证资格，另留新样本'
            : outcome;
          return [`A${i + 1} · V${index + 1} / V${n + 1}`, fixed.ref + ' / ' + (v.ref || '未填'),
            comparable ? '同条件 · 人工配对' : '不可直接比较 · ' + errors.join('；'),
            comparable ? `${score(fixed)}/2 → ${score(v)}/2` : '不排名',
            comparable ? `正常 ${fixed.normal} → ${v.normal}，坏样本 ${fixed.bad} → ${v.bad}` : '—',
            (v.disputed || '未填') + ' · 待审', v.reason || '未填',
            comparable ? decision : '补正后重试',
            comparable ? [v.selection, v.net, v.risk].map(x => x || '未填').join(' / ') : '—'];
        });
        get('attempts').innerHTML = table(['尝试与版本', '结果引用', '可比性', '已知正确数', '逐样本核对',
          '争议样本', '判断依据', '样例建议', '选股 / 扣费后 / 风险增量（基点）'], rows, esc);
        message.textContent = `A${rows.length} 已记录 · ${errors.length ? rows.at(-1)[2] : rows.at(-1)[7]}`;
      };
      return choices;
    },
  };

  sections.quant = (root, ctx) => editor(root, ctx, {
    review: experimentReview,
    title: '策略实验方案', action: '冻结草案', paused: true,
    note: 'Nasdaq 普通股 · 长线月末、短线每日，同期同池比较。NATR14 只提示风险。2024–2025 仅回顾。独立样本待核，无实验结果。冻结仅锁定本页参数副本。',
    fields: [
      ['hypothesis', '待验假设'], ['version', '数据与方法版本'],
      ['method', '策略方向', ['长线 12–1 月动量', '长线 毛利／总资产', '长线 两项等权', '短线 ROC10 追涨', '短线 ROC10 反转']],
      ['horizon', '观察期限', ['1 个月', '3 个月', '6 个月', '12 个月', '1 个交易日', '5 个交易日', '10 个交易日', '20 个交易日']],
      ['size', '入选数量', ['10', '20', '30', '50']], ['weight', '实验权重', ['等权', '评分加权', '波动调整']],
      ['period', '对照样本期', ['2015–2020 开发', '2021–2023 比较', '2024–2025 回顾']],
      ['pool', '同期样本资格与缺失处理'], ['control', '对照组与固定条件'],
      ['forward', '前向独立样本计划（可选）'], ['clock', '信号与假设成交时点（含时区）'],
      ['cost', '交易成本假设（基点）', 'decimal'], ['benchmark', '基准与许可依据'], ['criterion', '评价指标与否决条件'],
    ],
    optional: ['forward'],
    validate(v) {
      if (v.method.startsWith('长线') !== v.horizon.endsWith('个月')) return '长线按月、短线按交易日选择观察期限。';
      if (!decimal.test(v.cost)) return '交易成本须为非负数，单位为基点。';
      if ([v.selection, v.net, v.risk].some(x => x && !/^-?\d{1,12}(?:\.\d{1,6})?$/.test(x)))
        return '请用带正负方向的十进制数填写增量，最多 6 位小数。';
    },
  });

  sections.macro = (root, {boards, index, esc, go}) => {
    const board = boards[index];
    const rows = board?.rows ?? [];
    const links = [];
    const fields = [
      ['industry', '行业或宏观范围'], ['event', '事件'], ['date', '事件日期', 'date'],
      ['source', '原文出处或证据编号'], ['impact', '影响路径与反证'],
    ];
    root.innerHTML = `<div class="grid2"><section class="panel">
      <div class="panel-h"><h2>宏观与行业事件</h2><span class="badge warn">手工草案</span></div>
      <p class="muted">快照未提供行业分类。范围与影响由你填写，关联仅供查证。</p>
      ${fields.map(field).join('')}
      <p class="muted">${memory}</p>
      <div class="row">${button('link', '记录事件关联', 'primary')}${button('watch', '查看五榜')}</div>
      <p role="status" data-study="notice"></p>
      </section><section class="panel">
      <div class="panel-h"><h2>候选证据</h2><span class="badge warn">07T · 仅诊断</span></div>
      <p>${board ? `${esc(board.title)} · ${esc(board.day)}<br>截止 ${esc(board.cutoff)}` : '暂无当前榜单'}</p>
      ${field(['search', '搜索代码、名称、永久 ID、事项或申报编号', 'search'])}
      <label class="field">关联证券（可选）<select data-study="candidate" autocomplete="off"></select></label>
      <div data-study="evidence"></div></section></div>
      <section class="panel"><div class="panel-h"><h2>事件关联草案</h2>
      ${field(['filter', '筛选行业、事件或证券', 'search'])}</div>
      <div data-study="links"></div></section>`;
    const candidate = select(root, 'candidate');
    const notice = select(root, 'notice');
    const list = select(root, 'links');
    const security = r => `${r.code} · ${r.id}`;
    const selected = () => candidate.value === '' ? null : rows[Number(candidate.value)];
    function evidenceTable(r) {
      return table(['快照字段', '原记录'], [
        ['证券', `${security(r)} · ${r.name}`], ['名次', r.rank ?? '未评分'],
        ['事项', r.event || '未提供'], ['目录变动', r.change || '未提供'],
        ['申报编号', r.filing || '未提供'], ['收件 UTC', r.received || '未提供'],
      ], esc);
    }
    function showEvidence() {
      const r = selected();
      const detail = select(root, 'evidence');
      if (r) detail.innerHTML = evidenceTable(r);
      else detail.textContent = rows.length ? '未关联证券。可单独记录事件。' : '当前无候选，可先记录事件。';
    }
    function search() {
      const query = select(root, 'search').value.trim().toLowerCase();
      const options = [];
      rows.forEach((r, i) => {
        if (!query || [r.code, r.id, r.name, r.event, r.change, r.filing].some(x => x && String(x).toLowerCase().includes(query)))
          options.push(`<option value="${i}">${esc(security(r))}</option>`);
      });
      candidate.innerHTML = `<option value="">不关联 · 匹配 ${options.length} / ${rows.length}</option>` + options.join('');
      candidate.value = '';
      showEvidence();
    }
    function renderLinks() {
      const query = select(root, 'filter').value.trim().toLowerCase();
      list.innerHTML = links.map(({entry, row}, i) => {
        const target = row ? `${board.title} · ${board.day} · ${security(row)}` : '未关联证券';
        const {industry, event, date, source, impact} = entry;
        if (![industry, event, target].some(x => x.toLowerCase().includes(query))) return '';
        const timing = row && date > board.day ? '<span class="badge warn">晚于信号日，仅供事后复盘</span>' : '';
        return `<article><div class="panel-h"><h3>${esc(industry)} · ${esc(event)}</h3>
          ${button('remove-' + i, '移除草案')}</div>
          <p>${esc(date)} · ${esc(source)}</p><p>${esc(impact)}</p>
          <p class="muted">${esc(target)} ${timing}</p>
          ${row ? `<details><summary>核对 07T 原记录</summary>${evidenceTable(row)}</details>` : ''}</article>`;
      }).join('') || (links.length ? '未匹配，请调整筛选条件。' : '暂无关联草案。');
    }
    select(root, 'search').oninput = search;
    candidate.onchange = showEvidence;
    select(root, 'filter').oninput = renderLinks;
    select(root, 'watch').onclick = () => go('quant/watch');
    select(root, 'link').onclick = () => {
      const entry = read(root, fields);
      if (Object.values(entry).some(x => !x)) {
        notice.textContent = '请补充行业或宏观范围、事件、日期、出处和影响路径。';
        return;
      }
      const row = selected();
      if (links.some(item => item.row === row && fields.every(([k]) => item.entry[k] === entry[k]))) {
        notice.textContent = '本页已有相同记录。';
        return;
      }
      links.unshift({entry, row});
      select(root, 'filter').value = '';
      notice.textContent = row ? `已关联 ${security(row)}，证据待核。` : '已记录事件，未关联证券。';
      renderLinks();
    };
    list.onclick = e => {
      const key = e.target.closest('button')?.dataset.study;
      if (!key?.startsWith('remove-')) return;
      links.splice(Number(key.slice(7)), 1);
      notice.textContent = '已移除本页记录。';
      renderLinks();
    };
    search();
    renderLinks();
  };
})();
