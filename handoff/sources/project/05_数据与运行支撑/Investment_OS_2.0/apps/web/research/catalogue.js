;(() => {
  'use strict';
  const sections = window.PortalSections ??= {};
  const pageSize = 12;
  const frequencies = new Map([['daily', '日频'], ['monthly', '月频']]);
  const firstBatch = [
    ['JKP153:ret_12_1', '12–1 动量'], ['JKP153:gp_at', '毛利 / 总资产'],
    ['TALIB::ROC', '10 日涨跌幅'], ['TALIB::NATR', '14 日 NATR · 仅提示风险']
  ];
  const stages = [
    ['定义', 'definition'], ['覆盖', 'coverage'], ['复算', 'verification'],
    ['检验', 'effectiveness'], ['采用', 'adoption']
  ];

  function complete(data) {
    if (data?.status !== 'ok' || data.factors !== 527 || data.components !== 578 ||
        !Array.isArray(data.rows) || data.rows.length !== data.components ||
        !Number.isFinite(Date.parse(data.checked_at)) || typeof data.source !== 'string' ||
        !/^[a-f0-9]{64}$/.test(data.source_sha256)) return false;
    const fields = ['factor_id', 'component_id', 'purpose', 'formula', 'version', 'parameters',
      'legacy_coverage', ...stages.map(([, key]) => key)];
    return data.rows.every(r => frequencies.has(r?.frequency) &&
      fields.every(k => typeof r[k] === 'string' && r[k].trim()) &&
      /^[a-f0-9]{64}$/.test(r.definition_sha256)) &&
      new Set(data.rows.map(r => r.factor_id)).size === data.factors &&
      new Set(data.rows.map(r => JSON.stringify([r.factor_id, r.component_id]))).size === data.components;
  }

  function render(host, data, esc) {
    const {rows} = data;
    const checked = new Date(data.checked_at).toISOString().slice(0, 19).replace('T', ' ');
    const shortcuts = firstBatch.filter(([id]) => rows.some(row => row.factor_id === id));
    host.innerHTML = `<div class="panel">
      <div class="panel-h"><h2>因子目录 · ${data.factors} 项指标 / ${data.components} 个组件</h2>
        <span class="badge warn">只读研究</span></div>
      <p class="muted">${esc(data.source)} · 核对时间 ${checked} UTC · 索引 ${esc(data.source_sha256.slice(0, 12))}</p>
      <div class="row">
        <label class="field">检索<input data-search type="search" autocomplete="off" spellcheck="false"
          placeholder="因子编号、名称、组件、用途或公式"></label>
        <label class="field">频率<select data-frequency autocomplete="off">
          <option value="">全部</option><option value="daily">日频</option><option value="monthly">月频</option>
        </select></label>
        <button type="button" class="btn small" data-clear>重置</button>
        <span data-count class="muted" role="status"></span>
      </div>
      <div class="row" data-first>${shortcuts.length ? '首批定义' : ''}
        ${shortcuts.map(([id, label]) => `<button class="btn small" type="button" data-id="${id}">${label}</button>`).join('')}
      </div></div>
      <div class="grid2"><div class="panel" data-list></div>
        <div class="panel" data-detail aria-live="polite"></div></div>`;
    const search = host.querySelector('[data-search]');
    const frequency = host.querySelector('[data-frequency]');
    const count = host.querySelector('[data-count]');
    const list = host.querySelector('[data-list]');
    const detail = host.querySelector('[data-detail]');
    let matches, page, selected;

    function show() {
      const start = page * pageSize;
      const pages = Math.ceil(matches.length / pageSize);
      const row = matches[selected];
      count.textContent = `匹配 ${new Set(matches.map(r => r.factor_id)).size} 项指标 / ${matches.length} 个组件`;
      if (!row) {
        list.innerHTML = '<p>没有匹配的组件。请缩短关键词或重置筛选。</p>';
        detail.innerHTML = '';
        return;
      }
      list.innerHTML = `<div class="panel-h"><h2>指标与输出</h2><span class="muted">第 ${page+1} / ${pages} 页</span></div>
        <div class="table-wrap"><table><thead><tr><th>频率</th><th>因子编号</th><th>组件</th></tr></thead>
        <tbody>${matches.slice(start, start + pageSize).map((r, i) =>
          `<tr data-pick="${start+i}" class="${r === row ? 'selected' : ''}">
            <td>${frequencies.get(r.frequency)}</td>
            <td><button type="button" aria-pressed="${r === row}" aria-label="${esc(r.factor_id)} · ${esc(r.component_id)}">${esc(r.factor_id)}</button></td>
            <td>${esc(r.component_id)}</td></tr>`).join('')}</tbody></table></div>
        <div class="row"><button type="button" class="btn small" data-prev ${page ? '' : 'disabled'}>上一页</button>
        <button type="button" class="btn small" data-next ${page+1 < pages ? '' : 'disabled'}>下一页</button></div>`;
      const siblings = rows.filter(r => r.factor_id === row.factor_id);
      detail.innerHTML = `<div class="panel-h"><h2>${esc(row.factor_id)} ${esc(row.name || '')}</h2>
          <span class="muted">${frequencies.get(row.frequency)}</span></div>
        <div class="row">全部组件 ${siblings.map((r,i) =>
          `<button type="button" class="btn small${r === row ? ' primary' : ''}" data-related="${i}"
            aria-pressed="${r === row}">${esc(r.component_id)}</button>`).join('')}</div>
        <div class="block"><h3>用途与定义</h3><p>${esc(row.purpose)}</p><p>${esc(row.formula)}</p>
          ${row.explanation ? `<p>${esc(row.explanation)}</p>` : ''}
          <details><summary>参数、版本与定义文件摘要</summary>
            <p>${esc(row.parameters)}</p><p>${esc(row.version)}</p><code>${esc(row.definition_sha256)}</code></details>
        </div>
        <div class="block"><h3>${esc(row.component_id)} · 验收状态</h3>
          ${stages.map(([title, key]) => `<div class="kv"><span>${title}</span><span>${esc(row[key])}</span></div>`).join('')}
          <p class="muted">旧版覆盖记录 · ${esc(row.legacy_coverage)}。仅供追溯，当前版本须独立核验。</p>
          <p class="muted">目录不包含评分。07T 试排仅供诊断，不能用于正式仓位或订单。</p></div>`;
      detail.onclick = event => {
        const button = event.target.closest('[data-related]');
        if (!button) return;
        const target = siblings[Number(button.dataset.related)];
        if (matches.includes(target)) {
          select(matches.indexOf(target));
        } else {
          search.value = row.factor_id;
          filter(target);
        }
      };
    }

    function select(index) {
      if (!matches[index]) return;
      selected = index;
      page = Math.floor(index / pageSize);
      show();
    }
    function filter(target) {
      const query = search.value.toLowerCase().trim();
      const simple = s => s.toLowerCase().replace(/[\s–—-]/g,'');
      const shortcut = shortcuts.find(([,label])=>simple(query) && simple(label)===simple(query));
      const exact = rows.some(r => r.factor_id.toLowerCase() === query);
      const terms = query.split(/\s+/);
      matches = rows.filter(r => {
        if (frequency.value && frequency.value !== r.frequency) return false;
        if (shortcut) return r.factor_id === shortcut[0];
        if (exact) return r.factor_id.toLowerCase() === query;
        const label = shortcuts.find(([id])=>id === r.factor_id)?.[1] || '';
        const text = [r.factor_id, r.component_id, r.name, r.purpose, r.formula, r.explanation, r.version,label,simple(label)]
          .join(' ').toLowerCase();
        return terms.every(term => text.includes(term));
      });
      if (matches.length) select(target ? matches.indexOf(target) : 0);
      else show();
    }
    list.onclick = event => {
      const pick = event.target.closest('[data-pick]');
      if (pick) select(Number(pick.dataset.pick));
      if (event.target.closest('[data-prev]')) select((page-1) * pageSize);
      if (event.target.closest('[data-next]')) select((page+1) * pageSize);
    };
    search.oninput = frequency.onchange = () => filter();
    host.querySelector('[data-first]').onclick = event => {
      const button = event.target.closest('[data-id]');
      if (!button) return;
      search.value = button.dataset.id;
      frequency.value = '';
      filter();
    };
    host.querySelector('[data-clear]').onclick = () => {
      search.value = frequency.value = '';
      filter();
      search.focus();
    };
    filter();
  }

  sections.factors = async (root, ctx) => {
    root.innerHTML = '<div data-catalogue></div>';
    const host = root.querySelector('[data-catalogue]');
    host.innerHTML = '<p role="status">正在核对因子目录与定义文件…</p>';
    let data;
    let message = '未能读取因子目录。请检查本机 Portal 连接和只读接口。';
    try {
      const response = await fetch('/api/portal/catalogue', {
        cache: 'no-store', mode: 'same-origin', redirect: 'error', signal: globalThis.AbortSignal?.timeout?.(18000)
      });
      if (response.ok || response.status === 503) {
        message = '目录不完整或校验失败。请检查 T7 挂载、指标索引和定义文件版本。';
        if (response.ok) data = await response.json();
      }
    } catch {
      // Do not expose local paths or replace a failed read with a previous snapshot.
    }
    if (complete(data)) return render(host, data, ctx.esc);
    host.innerHTML = `<div class="panel"><p role="alert">${message}</p>
      <button type="button" class="btn small" data-retry>重试</button></div>`;
    host.querySelector('[data-retry]').onclick = () => sections.factors(root, ctx);
  };
})();
