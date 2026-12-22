;(() => {
  'use strict';
  const sections = window.PortalSections ??= {};
  const policy = {
    quote: ['原则原话', 'textarea'], meaning: ['解释草案（与原话分开）', 'textarea'],
    source: ['出处与原文位置'], scope: ['适用场景与范围'],
    kind: ['策略分类', ['强制约束', '可权衡偏好', '临时假设', '含义待确认']],
    rationale: ['分类依据或歧义'], rule: ['触发、持有与退出条件'], limits: ['硬限制、成本及异常处理'],
    portfolio: ['组合名称'], purpose: ['组合用途'], owner: ['归属人或团队'], strategy: ['策略标识'],
    mode: ['组合模式', ['试算', '模拟', '实际规划']], alias: ['账户别名（勿填账号或密钥）'],
    condition: ['拟生效条件'], expiry: ['拟失效日', 'date'], basis: ['修改或归属变更依据'],
  };
  const labels = {scope: '适用范围', trigger: '触发', holding: '持有', exit: '退出', costs: '成本', exception: '异常'};
  const keys = Object.keys(labels);
  const ruleFields = Object.fromEntries(keys.map(k => ['rule_' + k, [labels[k]]]));
  ruleFields.ruleText = ['带标签的规则原文', 'textarea'];
  const samples = {
    clause: ['测试条件', keys.slice(1).map(k => labels[k])], sampleUnit: ['样例单位（无量纲填 1）'],
    below: ['低于阈值的样例'], above: ['高于阈值的样例'],
  };
  const aliases = {'≤': '<=', '≥': '>=', '≠': '!=', '=': '==', '＝': '=='};
  function decimal(value) {
    const [whole, fraction = ''] = value.split('.');
    const digits = fraction.replace(/0+$/, '');
    const integer = BigInt(whole).toString();
    const sign = value.startsWith('-') && integer === '0' && digits ? '-' : '';
    return sign + integer + (digits ? '.' + digits : '');
  }

  function condition(text) {
    const match = /^([\p{L}_][\p{L}\d_]*(?:\.[\p{L}_][\p{L}\d_]*)*)\s*(<=|>=|==|!=|≤|≥|≠|＝|<|>|=)\s*(-?\d+(?:\.\d+)?)(?![eE]\d)\s*([A-Za-z]\w*|%|1|[\u4e00-\u9fff]+)?$/u.exec(text);
    if (!match) return null;
    const [, field, op, value, unit = '1'] = match;
    return {field, operator: aliases[op] || op, value: decimal(value), unit};
  }

  // Compare fixed-point inputs without rounding near the boundary.
  function side(value, threshold) {
    const places = s => (s.split('.')[1] || '').length;
    const scale = Math.max(places(value), places(threshold));
    const integer = s => BigInt(s.replace('.', '') + '0'.repeat(scale - places(s)));
    const delta = integer(value) - integer(threshold);
    return delta < 0n ? -1 : delta > 0n ? 1 : 0;
  }

  function parseRules(data) {
    const form = {}, text = {}, raw = [], errors = [];
    const hasForm = keys.some(k => data['rule_' + k].trim());
    const hasText = !!data.ruleText.trim();
    function add(target, label, input, location, original) {
      const key = keys.find(k => k === label || labels[k] === label);
      const value = key === 'scope' ? input : condition(input);
      raw.push([location, original]);
      if (!key) {
        errors.push(location + ' 未解析');
        return;
      }
      if (!value) errors.push(location + ' 需细化');
      if (key in target && JSON.stringify(target[key]) !== JSON.stringify(value)) {
        errors.push(labels[key] + ' 定义冲突');
        target[key] = null;
      } else target[key] = value;
    }
    for (const k of keys) {
      const v = data['rule_' + k];
      if (v.trim()) add(form, k, v.trim(), '表单 · ' + labels[k], v);
    }
    const lines = data.ruleText.split(/\r?\n/);
    for (let i = 0; i < lines.length; i++) {
      const line = lines[i].trim().replace(/^[-*]\s+/, '');
      if (!line) continue;
      const location = '第 ' + (i + 1) + ' 行';
      const heading = /^#+\s*(.+)$/.exec(line);
      const pair = /^([^:：]+)[:：](.*)$/.exec(line);
      if (heading && lines[i + 1] && !/^[#]|[:：]/.test(lines[i + 1].trim())) {
        add(text, heading[1].trim(), lines[i + 1].trim(), location + ' 起', lines[i] + '\n' + lines[i + 1]);
        i++;
      } else if (pair) add(text, pair[1].trim(), pair[2].trim(), location, lines[i]);
      else add(text, condition(line) ? 'trigger' : '', line, location, lines[i]);
    }
    const fields = hasForm ? form : text;
    for (const k of keys) {
      if (hasForm && hasText && JSON.stringify(form[k]) !== JSON.stringify(text[k]))
        errors.push(labels[k] + ' 两种录入不一致');
      else if (!fields[k]) errors.push(labels[k] + ' 未定');
    }
    return {form, text, fields, raw, errors, both: hasText && hasForm};
  }

  const groups = {
    view: {
      title: '个人观点', fields: {
        subject: ['对象或永久 ID'], direction: ['方向', ['看多', '看空', '中性', '未定']],
        reason: ['理由'], evidence: ['证据出处与版本'], doubt: ['不确定性或反证'], until: ['观点截止日', 'date'],
      },
    },
    goal: {
      title: '目标与期限', fields: {
        asset: ['目标对象或永久 ID'], path: ['机会路径', ['长线', '短线']], aim: ['研究目标'],
        lookback: ['回看长度（含单位）'], deadline: ['机会到期日', 'date'], horizon: ['预计兑现期限（含单位）'],
        cadence: ['复核间隔（含单位）'], trigger: ['重评条件'], liquidity: ['资金用途与流动性冲突'],
      },
    },
    diary: {
      title: '决策日记', fields: {
        diaryRef: ['关联观点、目标或旧日记', 'ref'], at: ['决策时刻（本地）', 'datetime-local'],
        facts: ['当时证据'], opinion: ['当时系统意见（手录）'], decision: ['个人决定'],
        conflict: ['分歧', ['有分歧', '无分歧', '待核']], intervention: ['干预或未交易原因'], question: ['待复盘问题'],
      },
    },
    review: {
      title: '失效与人工复核', fields: {
        reviewRef: ['复核对象', 'ref'], finding: ['复核意见', ['含义或来源冲突', '证据失效', '拟撤回', '保留分歧', '建议修订', '待补证']],
        reviewer: ['复核人别名'], detail: ['意见依据与下一步', 'textarea'],
      },
    },
  };

  function inputs(fields) {
    return Object.entries(fields).map(([key, [label, type]]) => {
      const attrs = `data-policy="${key}" autocomplete="off"`;
      let control;
      if (Array.isArray(type)) {
        control = `<select ${attrs}><option value="">请选择</option>${type.map(v => `<option>${v}</option>`).join('')}</select>`;
      } else if (type === 'ref') control = `<select ${attrs}></select>`;
      else if (type === 'textarea') control = `<textarea ${attrs}></textarea>`;
      else control = `<input ${attrs} type="${type || 'text'}">`;
      return `<label class="field">${label}${control}</label>`;
    }).join('');
  }

  sections.policy = (root, {esc}) => {
    const versions = [];
    const records = [];
    const events = [];
    const versionFields = {...policy, ...ruleFields};
    const drafts = new Map();
    let active = '';
    const get = key => root.querySelector(`[data-policy="${key}"]`);
    const read = fields => Object.fromEntries(Object.keys(fields).map(k => [k, get(k).value]));
    const write = (fields, values) => {
      for (const k of Object.keys(fields)) get(k).value = values?.[k] ?? '';
    };
    const button = (id, label) => `<button class="btn small" type="button" data-policy="${id}">${label}</button>`;
    const allFields = Object.assign({}, versionFields, samples, ...Object.values(groups).map(g => g.fields));
    const missing = (fields, data) => Object.entries(fields)
      .filter(([key, [, type]]) => type !== 'ref' && key !== 'basis' && !data[key].trim())
      .map(([, [label]]) => label);
    const expired = date => date && Date.parse(date + 'T23:59:59.999') < Date.now();
    const warning = text => `<p class="muted">${esc(text)}</p>`;
    const show = value => value?.trim() ? esc(value).replaceAll('\n', '<br>') : '未定';
    const display = (key, value) => key === 'quote' ? `<pre><span>${esc(value)}</span></pre>` : show(value);
    const card = (fields, data) => `<dl class="kv">${Object.entries(fields).map(([key, [label]]) =>
      `<dt>${label}</dt><dd>${display(key, data[key])}</dd>`
    ).join('')}</dl>`;

    root.innerHTML = `<section class="panel">
      <div class="panel-h"><h2>原则、目标与决策日记</h2><span class="badge warn">本页草案 · 未授权</span></div>
      <p class="muted">仅在本页内存保留，重新挂载即清空。归属与账户别名只用于区分组合。所有版本均不生效。</p>
      <div class="row"><label class="field">原则历史与关联版本<select data-policy="version" autocomplete="off"></select></label>
        ${button('refresh', '重新检查期限')}</div>
      <div data-policy="history"></div>
      <details class="dt" data-policy="lifecycle" hidden><summary>版本选择与撤回 · 仅作人工演练</summary>
        <p class="muted">选择只标记本页对照版本。同一修订链内重新选择会替代旧标记，撤回后不回退。不会确认真实授权。</p>
        <div class="grid2 even">${inputs({actionReason:['本次选择或撤回的依据']})}
          <label class="field">按记录时点回看<select data-policy="asOf" autocomplete="off"></select></label></div>
        <div class="row">${button('choose','选作对照草案')}${button('withdraw','撤回对照标记')}</div>
        <div role="status" data-policy="state"></div></details>
      <details class="dt" open><summary>编辑原则与组合身份</summary>
        <p class="muted">只需原话即可留稿。缺项保留未定，修订从选定版本另建。选择「新建」可登记其他组合。</p>
        <div class="grid2 even">${inputs(policy)}</div>
        <details class="dt"><summary>可检验规则 · 表单与文字</summary>
          <p class="muted">任选一种录入，两种都填时逐项核对。每项写一个条件，如 price ≤ 10.50 USD。省略单位表示无量纲。文字每行写「触发：price ≤ 10.50 USD」这样的标签和值。仅解析，不执行代码。</p>
          <div class="grid2 even">${inputs(ruleFields)}</div>
          ${button('parse','核对六项与原文')}<div data-policy="parsed"></div>
          <p class="muted">填写阈值两侧的人工样例。等于阈值的样例由页面补充。缺值或单位不符不作判断。</p>
          <div class="grid2 even">${inputs(samples)}</div>
          ${button('testRule','检查阈值边界')}<div role="status" data-policy="results"></div>
        </details>
        <div class="row">${button('preview', '查看变更差异')}${button('save', '另存为草案版本')}</div>
        <div data-policy="diff"></div></details>
      <p role="status" data-policy="notice"></p>
      <div data-policy="related" hidden>
        <p class="muted">以下记录关联当前选定的历史版本。日记按录入顺序追加，补记或修订请关联原记录。</p>
        ${Object.entries(groups).map(([key, g]) => `<details class="dt"><summary>${g.title}</summary>
          <div class="grid2 even">${inputs(g.fields)}</div>${button(key, '追加' + g.title)}</details>`).join('')}
        <div data-policy="timeline"></div>
      </div></section>`;
    const notice = get('notice');
    const diff = get('diff');
    const changed = (a, b) => Object.keys(versionFields).filter(k => a[k] !== b[k]);
    function differences(before, after) {
      const keys = changed(before, after);
      if (!keys.length) return '与所选版本相同。';
      return `<div class="table-wrap"><table><thead><tr><th>字段</th><th>原版本</th><th>变更后</th></tr></thead>
        <tbody>${keys.map(k => `<tr><td>${versionFields[k][0]}</td><td>${display(k, before[k])}</td><td>${display(k, after[k])}</td></tr>`).join('')}</tbody></table></div>`;
    }

    const currentVersion = () => versions.find(v => v.id === active);
    const chain = v => events.filter(e => e.version.family === v.family);
    const lastChoice = rows => rows.filter(e => e.action !== '留稿').at(-1);
    function showState(v) {
      const rows = chain(v);
      const at = get('asOf');
      const saved = at.value;
      at.innerHTML = '<option value="">最新</option>' + rows.map((e, i) =>
        `<option value="${i}">${i + 1} · ${e.time} · ${e.version.id} ${e.action}</option>`).join('');
      at.value = saved;
      const history = saved === '' ? rows : rows.slice(0, Number(saved) + 1);
      const last = lastChoice(history);
      const status = !last ? '未选择' : last.action === '撤回' ? last.version.id + ' 已撤回，无对照' : last.version.id + ' 仅作对照';
      get('state').innerHTML = `<p>正在查看 ${v.id} · ${status} · 未授权</p>` +
        history.map(e => `<p class="muted">${e.time} · ${e.version.id} ${e.action} · ${show(e.reason)}</p>`).join('');
      get('choose').disabled = get('withdraw').disabled = saved !== '';
    }
    get('asOf').onchange = () => showState(currentVersion());
    function recordChoice(action) {
      const v = currentVersion();
      const reason = get('actionReason').value.trim();
      if (!v || get('version').value !== active || get('asOf').value || changed(v.data, read(versionFields)).length)
        return notice.textContent = '版本不明、正在回看或内容已变，保持待定。请核对已留稿的版本。';
      if (!reason) return notice.textContent = '请填写本次依据。';
      const rows = chain(v), last = lastChoice(rows);
      const selected = last?.action === '选择' && last.version === v;
      if (action === '撤回') {
        if (!selected) return notice.textContent = '此版本不是当前对照，无法撤回。';
      } else {
        if (selected) return notice.textContent = '已是当前对照。';
        if (versions.filter(x => x.family === v.family).at(-1) !== v || expired(v.data.expiry) ||
            rows.some(e => e.version === v && e.action === '撤回'))
          return notice.textContent = '已有新版、已过期或已撤回，原版本仅供回看。';
        if (!v.data.scope.trim() || !v.data.condition.trim() || !v.data.owner.trim())
          return notice.textContent = '请另存修订版，补齐适用范围、拟生效条件与归属。';
      }
      events.push({version: v, action, reason, time: new Date().toISOString()});
      get('actionReason').value = '';
      showState(v);
      notice.textContent = v.id + ' 对照标记已更新，仅限本页。';
    }
    get('choose').onclick = () => recordChoice('选择');
    get('withdraw').onclick = () => recordChoice('撤回');

    function clearRule() {
      get('parsed').textContent = get('results').textContent = '';
    }
    const describe = v => typeof v === 'string' ? v : v ? [v.field, v.operator, v.value, v.unit].join(' ') : '—';
    function checkRules() {
      const draft = parseRules(read(ruleFields));
      const {form, text, raw, errors, both} = draft;
      const status = errors.length ? '需细化 · ' + errors.join('、') : both ? '表单与文字六项一致' : '六项已解析，仅为草案';
      get('parsed').innerHTML = warning(status) +
        `<div class="table-wrap"><table><thead><tr><th>所需数据</th><th>表单</th><th>文字</th></tr></thead><tbody>${
          keys.map(k => `<tr><td>${labels[k]}</td><td>${esc(describe(form[k]))}</td><td>${esc(describe(text[k]))}</td></tr>`).join('')
        }</tbody></table></div><details class="dt"><summary>逐项原文与位置</summary>${
          raw.map(([location, value]) => `<p>${location} · ${show(value)}</p>`).join('')
        }</details>`;
      get('results').textContent = '';
      return draft;
    }
    get('parse').onclick = checkRules;
    for (const key of Object.keys(samples)) {
      get(key).oninput = get(key).onchange = () => { get('results').textContent = ''; };
    }
    get('testRule').onclick = () => {
      const {fields, errors} = checkRules();
      const out = get('results');
      const {clause, sampleUnit, below, above} = read(samples);
      const test = fields[keys.slice(1).find(k => labels[k] === clause)];
      if (errors.length || !test) return out.textContent = '请先核对规则并选择测试条件。';
      if (sampleUnit.trim() !== test.unit) return out.textContent = '单位缺失或不符，需要 ' + test.unit;
      if (![below, above].every(s => /^-?\d+(?:\.\d+)?$/.test(s.trim())))
        return out.textContent = '样例缺失或格式不符，请填写十进制数。';
      const values = [below.trim(), test.value, above.trim()];
      const signs = values.map(v => side(v, test.value));
      if (signs[0] !== -1 || signs[2] !== 1) return out.textContent = '样例须分别严格低于和高于阈值。';
      const matches = {'<': [-1], '<=': [-1, 0], '==': [0], '!=': [-1, 1], '>=': [0, 1], '>': [1]};
      out.textContent = describe(test) + ' · ' + values.map((v, i) =>
        v + ' ' + (matches[test.operator].includes(signs[i]) ? '符合' : '不符合')).join(' / ');
    };

    function render() {
      const current = versions.find(v => v.id === active);
      get('related').hidden = get('lifecycle').hidden = !current;
      if (current) showState(current);
      get('version').innerHTML = '<option value="">新建原则或组合</option>' + versions.map(({id, data}) =>
        `<option value="${id}">${id} · ${[data.portfolio, data.strategy, data.mode, data.alias, data.owner].map(show).join(' / ')}</option>`
      ).join('');
      get('version').value = active;
      if (!current) {
        get('history').textContent = '请先录入原话并保留一个版本。';
        get('timeline').textContent = '';
        return;
      }
      const {id, time, data, parent} = current;
      const issues = missing(policy, data);
      if (!data.kind || data.kind === '含义待确认') issues.push('原意待澄清，不作硬限制');
      if (expired(data.expiry)) issues.push('拟定期限已过，需人工复核');
      const children = versions.filter(v => v.parent === current).map(v => v.id);
      if (children.length) issues.push('另有修订 ' + children.join('、') + '，不自动替代');
      const items = records.filter(r => r.version === id);
      if (items.some(r => r.group === 'review')) issues.push('已有人工复核草案，请查阅下方记录');
      get('history').innerHTML = `<h3>${id} · ${parent ? '修订自 ' + parent.id : '独立草案'} · ${time}</h3>
        <p>原话</p><div class="table-wrap">${display('quote', data.quote)}</div>
        <p>解释草案　${show(data.meaning)}</p>
        ${issues.length ? warning('待核 · ' + issues.join('、')) : ''}
        ${parent ? differences(parent.data, data) : ''}
        <details class="dt"><summary>查看完整原始版本</summary>${card(policy, data)}</details>`;

      const refs = `<option value="">仅关联 ${id}</option>` + items.map(r =>
        `<option value="${r.id}">${r.id} · ${groups[r.group].title}</option>`).join('');
      for (const key of ['diaryRef', 'reviewRef']) {
        const ref = get(key);
        const saved = ref.value;
        ref.innerHTML = refs;
        ref.value = items.some(r => r.id === saved) ? saved : '';
      }
      get('timeline').innerHTML = `<h3>${id} · 关联记录 ${items.length} 条</h3>` + items.map(r => {
        const g = groups[r.group], d = r.data;
        const flags = missing(g.fields, d);
        if (expired(d.until)) flags.push('观点已到期');
        if (expired(d.deadline)) flags.push(d.path + '机会已到期，单独重评');
        if (d.conflict === '有分歧') flags.push('存在分歧，需人工复核');
        if (r.group === 'review') flags.push(d.finding + ' · 仅为人工意见，未改变原记录');
        if (r.group === 'view') {
          const others = items.filter(x => x !== r && x.group === 'view');
          if (others.some(x => x.data.subject.trim() === d.subject.trim() &&
            ((d.direction === '看多' && x.data.direction === '看空') || (d.direction === '看空' && x.data.direction === '看多'))))
            flags.push('同一对象有相反观点，人工复核');
          if (d.evidence.trim() && others.some(x => x.data.evidence.trim() === d.evidence.trim()))
            flags.push('证据重复引用，不重复计入');
        }
        const stamp = d.at && Date.parse(d.at) < Date.parse(r.time) ? '事后补记于' : '录入于';
        return `<details class="dt" open><summary>${r.id} · ${g.title} · ${stamp} ${r.time}</summary>
          ${flags.length ? warning('待核 · ' + flags.join('、')) : ''}${card(g.fields, d)}</details>`;
      }).join('');
    }

    function switchVersion(id, saved = false) {
      const buffer = read(allFields);
      if (saved) for (const key of Object.keys(versionFields)) delete buffer[key];
      get('actionReason').value = get('asOf').value = '';
      clearRule();
      drafts.set(active, buffer);
      active = id;
      render();
      const version = versions.find(v => v.id === id);
      write(allFields, {...version?.data, ...drafts.get(id)});
      notice.textContent = '';
      diff.textContent = '';
    }

    get('version').onchange = () => switchVersion(get('version').value);
    get('refresh').onclick = render;
    for (const key of Object.keys(versionFields)) {
      get(key).oninput = get(key).onchange = () => {
        notice.textContent = '';
        diff.textContent = '';
        clearRule();
      };
    }
    get('preview').onclick = () => {
      const base = versions.find(v => v.id === active);
      diff.innerHTML = base ? differences(base.data, read(versionFields)) : '新建草案没有上一个版本。';
    };
    get('save').onclick = () => {
      const data = read(versionFields);
      const parent = versions.find(v => v.id === active);
      if (!data.quote.trim()) {
        notice.textContent = '请保留原则原话。';
        return;
      }
      if (parent && !changed(parent.data, data).length) {
        notice.textContent = '没有变更，不重复建立修订版。';
        return;
      }
      if (parent && (!data.basis.trim() || data.basis === parent.data.basis)) {
        notice.textContent = '请单独填写本次修改或归属变更依据。';
        return;
      }
      const id = 'V' + (versions.length + 1);
      const version = {id, parent, family: parent?.family ?? id, data: Object.freeze(data), time: new Date().toISOString()};
      versions.push(version);
      events.push({version, action: '留稿', reason: data.basis, time: version.time});
      switchVersion(id, true);
      notice.textContent = id + ' 已留稿。未变更任何账户、所有权或授权。';
    };
    for (const [group, g] of Object.entries(groups)) {
      get(group).onclick = () => {
        const version = versions.find(v => v.id === active);
        if (!version) return;
        const data = read(g.fields);
        const ref = data.diaryRef || data.reviewRef;
        if (ref && !records.some(r => r.version === active && r.id === ref)) {
          notice.textContent = '关联对象不属于当前版本，请重新选择。';
          return;
        }
        if ((group === 'view' && !data.subject.trim()) ||
            (group === 'goal' && (!data.asset.trim() || !data.path)) ||
            (group === 'diary' && (!data.decision.trim() || !data.at)) ||
            (group === 'review' && (!data.finding || !data.detail.trim() || !data.reviewer.trim()))) {
          notice.textContent = {
            view: '请填写观点对象。', goal: '请填写目标对象并选择长短线。',
            diary: '请补充决策时刻和个人决定。', review: '请填写复核意见、复核人别名和依据。',
          }[group];
          return;
        }
        if (data.at && !(Date.parse(data.at) <= Date.now())) {
          notice.textContent = '请核对决策时间，不能将未来决定补记为历史。';
          return;
        }
        const id = 'R' + (records.length + 1);
        records.push({id, group, version: active, time: new Date().toISOString(), data: Object.freeze(data)});
        write(g.fields);
        render();
        notice.textContent = `${id} 已关联 ${active}。仅引用已留稿的版本。`;
      };
    }
    render();
  };
})();
