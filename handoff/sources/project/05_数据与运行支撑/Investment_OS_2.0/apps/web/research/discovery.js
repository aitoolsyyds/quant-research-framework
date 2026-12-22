;(() => {
  'use strict';
  const sections = window.PortalSections ??= {};
  const decisions = ['未填写', '证据不足', '观察', '放弃'];
  const pageSize = 15;
  const drafts = new Map();
  const notebooks = new Map();
  const manual = new Map();
  const following = new Set();
  let selected = null;
  const filters = {scope: '当前榜', decision: '全部结论', price: '全部条件', sort: '原榜顺序',
    query: '', followed: false, page: 0};

  // A ticker can change or be reused. Only pool evidence for the same ID, horizon and day.
  function catalog(boards) {
    const cards = new Map();
    for (const board of boards) {
      const line = board.title?.startsWith('长线') ? '长线' :
        board.title?.startsWith('短线') ? '短线' : '期限未知';
      for (const row of board.rows) {
        if (typeof row.id !== 'string' || !row.id.trim()) continue;
        const key = JSON.stringify([row.id, line, board.day]);
        if (!cards.has(key)) cards.set(key, {key, line, day: board.day, row, evidence: []});
        cards.get(key).evidence.push({board, row});
      }
    }
    return new Map([...cards, ...manual]);
  }

  function select(label, field, values, current) {
    return `<label class="field">${label}<select data-field="${field}" autocomplete="off">${values.map(v =>
      `<option${v === current ? ' selected' : ''}>${v}</option>`).join('')}</select></label>`;
  }

  function priceOf(draft) {
    const value = draft?.price?.trim();
    if (!value) return null;
    const n = Number(value);
    return /^\d+(\.\d+)?$/.test(value) && Number.isFinite(n) && n > 0 ? n : null;
  }

  function followButton(card, esc) {
    const on = following.has(card.key);
    return `<button type="button" class="btn small" data-follow="${esc(card.key)}"
      aria-pressed="${on}" aria-label="关注 ${esc(card.row.code)} ${card.line}">${on ? '取消关注' : '关注'}</button>`;
  }

  const notice = `<p class="muted"><span class="badge warn">07T · C 级试排</span>
    仅供个人研究。关注和手填草案刷新即清空，不生成推荐、仓位或订单。</p>`;

  sections.opportunities = (root, {boards, index, esc, go}) => {
    const cards = catalog(boards);
    const current = boards[index] || boards[0];
    root.innerHTML = `<div class="panel" data-discovery>
      <div class="panel-h"><h2>机会筛选</h2><span class="muted">${current ?
        esc(current.title + ' · ' + current.day) : '未载入快照'}</span></div>
      ${notice}
      <div class="row">
        <label class="field">查找证券<input type="search" data-field="query" autocomplete="off"
          placeholder="代码、名称或永久 ID" value="${esc(filters.query)}"></label>
        ${select('期限', 'scope', ['当前榜', '长线', '短线', '手工', '全部期限'], filters.scope)}
        ${select('个人结论', 'decision', ['全部结论', ...decisions], filters.decision)}
        ${select('价格上限', 'price', ['全部条件', '已填写', '未设或无效'], filters.price)}
        ${select('排序', 'sort', ['原榜顺序', '长线优先', '短线优先', '个人结论', '上限从低到高', '上限从高到低'], filters.sort)}
        <label><input type="checkbox" data-field="followed"${filters.followed ? ' checked' : ''}> 只看关注</label>
      </div>
      <p class="muted">按永久 ID、期限和信号日合并。同一期保留各榜名次。价格上限为个人假设，快照无现价，无法判断是否触发。</p>
      <div class="row"><label class="field">独立手工卡<input data-manual autocomplete="off" maxlength="100" placeholder="证券永久 ID"></label>
        <button type="button" class="btn small" data-create="manual">打开或新建</button>
        <span class="muted" data-message role="status">不引用榜单，可按手工筛选。</span></div>
      <div data-results></div></div>`;
    const view = root.querySelector('[data-discovery]');
    const results = view.querySelector('[data-results]');
    function render() {
      const q = filters.query.trim().toUpperCase();
      const matches = [];
      for (const card of cards.values()) {
        const {row, key, evidence} = card;
        const source = evidence.find(e => e.board === current);
        if (filters.scope === '当前榜' ? !source && (current || card.line !== '手工') :
          filters.scope !== '全部期限' && filters.scope !== card.line) continue;
        if (filters.followed && !following.has(key)) continue;
        if (q && !matchesQuery(row, q)) continue;
        const draft = drafts.get(key);
        const decision = draft?.decision || decisions[0];
        const price = priceOf(draft);
        if (filters.decision !== '全部结论' && filters.decision !== decision) continue;
        if (filters.price !== '全部条件' && (filters.price === '已填写') !== (price !== null)) continue;
        matches.push({card, decision, price, source});
      }
      const by = filters.sort;
      matches.sort((a, b) => {
        if (by.startsWith('上限')) {
          if (a.price == null || b.price == null) return Number(a.price == null) - Number(b.price == null);
          return by === '上限从低到高' ? a.price - b.price : b.price - a.price;
        }
        if (by === '个人结论') return decisions.indexOf(a.decision) - decisions.indexOf(b.decision);
        if (by.endsWith('优先')) return Number(by.startsWith(b.card.line)) - Number(by.startsWith(a.card.line));
        if (filters.scope === '当前榜') return (a.source?.row.rank ?? Number.MAX_VALUE) - (b.source?.row.rank ?? Number.MAX_VALUE);
        return 0;
      });
      const pages = Math.ceil(matches.length / pageSize);
      filters.page = Math.max(0, Math.min(filters.page, pages - 1));
      const start = filters.page * pageSize;
      if (!pages) {
        results.innerHTML = `<p role="status">${cards.size ? '没有匹配的研究卡，请调整筛选条件。' : '快照中没有可定位的证券。'}</p>`;
        return;
      }
      results.innerHTML = `<div class="panel-h"><span role="status">${matches.length} 张研究卡 · 第 ${filters.page+1} / ${pages} 页</span>
        <div class="row"><button type="button" class="btn small" data-page="-1" ${!start ? 'disabled' : ''}>上一页</button>
        <button type="button" class="btn small" data-page="1" ${filters.page+1 === pages ? 'disabled' : ''}>下一页</button></div></div>
        <div class="table-wrap"><table><thead><tr><th>证券 / 永久 ID</th><th>期限 / 信号日</th><th>试排名次</th>
        <th>个人结论</th><th>价格条件（美元/股）</th><th>研究卡</th></tr></thead><tbody>
        ${matches.slice(start, start+pageSize).map(({card, decision, price}) => {
          const {row, key} = card;
          const book = notebooks.get(key);
          return `<tr><td><b>${esc(row.code)}</b> · ${esc(row.id)}<br><small>${esc(row.name)}</small></td>
            <td>${card.line}<br>${esc(card.day)}</td>
            <td>${card.evidence.map(({board, row}) => esc(board.label) + ' ' + rank(row)).join('<br>') || '未引用'}</td>
            <td>${esc(decision)}${book ? `<br><small>手工线索 ${book.events.length} · ${book.watch.at(-1)?.state || '未跟踪'}${book.events.some(e =>
              e.reason === '修订重评') ? ' · 有修订' : ''}</small>` : ''}</td>
            <td>${price == null ? '—' : '≤ ' + esc(drafts.get(key).price.trim())}</td>
            <td>${followButton(card, esc)} <button type="button" class="btn small primary" data-card="${esc(key)}">研究卡</button></td></tr>`;
        }).join('')}</tbody></table></div>`;
    }
    view.oninput = ({target}) => {
      const field = target.dataset.field;
      if (!field || !Object.hasOwn(filters, field)) return;
      filters[field] = field === 'followed' ? target.checked : target.value;
      filters.page = 0;
      render();
    };
    view.onclick = ({target}) => {
      const {card, follow, page} = target.dataset;
      if (target.dataset.create === 'manual') {
        const id = view.querySelector('[data-manual]').value.trim();
        if (!id) {
          view.querySelector('[data-message]').textContent = '请先填写证券永久 ID。';
          return;
        }
        selected = JSON.stringify(['manual', id]);
        manual.set(selected, {key:selected, row:{id, code:id, name:'手工卡'}, line:'手工', day:'独立草案', evidence:[]});
        filters.scope = '手工';
        return go('research');
      }
      if (cards.has(card)) {
        selected = card;
        go('research');
        return;
      }
      if (cards.has(follow)) toggleFollow(follow);
      else if (page) filters.page += Number(page);
      else return;
      render();
    };
    render();
  };

  function toggleFollow(key) {
    if (following.has(key)) following.delete(key);
    else following.add(key);
  }

  function matchesQuery(row, q) {
    return [row.code, row.id, row.name].some(v => v?.toUpperCase().includes(q));
  }

  function rank(row) {
    return Number.isInteger(row.rank) && row.rank > 0 ? '第 ' + row.rank + ' 名' : '未评分';
  }

  function evidencePanel(card, esc) {
    const text = v => esc(v == null || v === '' ? '未提供' : v);
    const pct = n => Number.isFinite(n) ? n.toFixed(2) + '%' : '未提供';
    return `<div class="panel"><div class="panel-h"><h3>公告、财报与试排依据</h3></div>
      <p class="muted">公告仅供事后核对，不能推定信号日已知。NATR14 仅作波动参考。</p>
      ${card.evidence.map(({board, row}) => `
        <details open><summary>${text(board.title)} · ${rank(row)}</summary>
          <p>${text(row.reason)}</p>
          <p>${card.line === '短线' ? 'ROC10' : '12–1 动量'} ${pct(row.move)}　毛利 / 总资产 ${pct(row.gp)}</p>
          ${row.a == null && row.b == null ? '' : `<p>动量百分位 ${text(row.a)} · 毛利资产比百分位 ${text(row.b)}</p>`}
          <p>NATR14 ${pct(row.vol)} · ${text(row.riskDay)} · ${text(row.risk)}</p>
          <p>目录状态 ${text(row.status)} · ${text(row.directory)}　变动 ${text(row.change)}</p>
          <p>事项 ${text(row.event)}<br>申报编号 ${text(row.filing)} · 收件（UTC）${text(row.received)}</p>
          <p class="muted">类别复核 ${text(row.category)} · ${text(row.evidence)}<br>
            ${text(board.file)} · 截止 ${text(board.cutoff)} · ${text(board.note)}</p>
        </details>`).join('')}
      <p class="muted">未附完整财报或公告正文。可在五榜观察按永久 ID 查原件索引，再核对申报编号。</p>
      <button type="button" class="btn small" data-route="quant/watch">前往五榜观察</button></div>`;
  }

  function editor(card, esc) {
    const draft = drafts.get(card.key) || {};
    const field = (key, label, type = '') => {
      const value = esc(draft[key] ?? '');
      return `<label class="field">${label}${type ?
        `<input data-field="${key}" type="${type}" value="${value}" autocomplete="off">` :
        `<textarea data-field="${key}" rows="2" autocomplete="off" spellcheck="false">${value}</textarea>`}</label>`;
    };
    return `<div class="panel"><div class="panel-h"><h3>个人判断草案</h3><span class="badge warn">仅本页内存</span></div>
      <p class="muted">输入时暂存。快照未提供估值或现价，排名不能用作估值。正式候选判定未开放。</p>
      <div class="grid2 even">
        ${select('个人结论', 'decision', decisions, draft.decision)}
        ${field('price', '观察价上限（美元/股）', 'text')}
        ${field('horizon', '预期周期', 'text')}${field('until', '有效至', 'date')}
      </div>
      <p data-validation role="status">${priceWarning(draft)}</p>
      ${field('thesis', '研究假设与支持证据')}
      ${field('financial', '财报期间、原文位置与待核数字')}
      ${field('counter', '反证、替代解释与证据缺口')}
      ${field('valuation', '估值区间、币种、方法与假设')}
      ${field('failure', '风险与判断失效条件')}
      ${field('review', '重评草案 · 触发条件、待查事项与复核日期')}
      <p class="muted">留存一份当时的判断供对照，刷新即清空。不会提交任务或安排提醒。</p>
      <button type="button" class="btn primary" data-review="save">留存重评草案</button>
      <div data-reviews aria-live="polite">${reviewHistory(draft, esc)}</div></div>`;
  }

  function priceWarning(draft) {
    return draft.price?.trim() && priceOf(draft) == null ? '请输入大于零的十进制价格。当前输入不计入已填写条件。' : '';
  }

  function reviewHistory(draft, esc) {
    return (draft.history || []).map((entry, i) => `
      <details open><summary>重评草案 ${i+1} · ${esc(entry.decision || decisions[0])}</summary>
        <p>${esc(entry.review)}</p>
        <p class="muted">原假设 · ${esc(entry.thesis || '未填写')}<br>
          周期 · ${esc(entry.horizon || '未填写')}　有效至 · ${esc(entry.until || '未填写')}<br>
          观察价上限（美元/股） · ${priceOf(entry) == null ? '未设或无效' : esc(entry.price)}<br>
          财报笔记 · ${esc(entry.financial || '未填写')}<br>
          反证 · ${esc(entry.counter || '未填写')}<br>估值 · ${esc(entry.valuation || '未填写')}<br>
          失效条件 · ${esc(entry.failure || '未填写')}</p>
      </details>`).join('');
  }

  function notebook(key) {
    if (!notebooks.has(key)) notebooks.set(key, {form:{}, events:[], watch:[], trend:''});
    return notebooks.get(key);
  }

  function addEvent(book, draft) {
    const {form:f, events} = book;
    const {topic, documentId, revision, fact, source, previous} = f;
    if (!topic || !revision || !fact || !source) return '请填写主题、版本、核心事实与来源。';
    const chain = events.filter(e => documentId && e.documentId === documentId);
    const same = chain.find(e => e.revision === revision);
    if (same) {
      if (same.fact !== fact) return '同版本事实冲突，未合并。请核实版本并单列修订。';
      if (same.sources.includes(source)) return '该来源已记录。';
      same.sources.push(source);
      return '已追加同版来源，不重复触发。';
    }
    const prior = chain.at(-1);
    if ((prior || previous) && prior?.revision !== previous) return '请核对上版编号，须衔接本卡最近版本。';
    const related = events.filter(e => e.topic === topic && (!documentId || e.documentId !== documentId));
    if (!documentId && related.some(e => !e.documentId && e.revision === revision &&
      e.fact === fact && e.sources.includes(source))) return '该来源已记录。';
    const reason = prior ? (prior.fact === fact ? '版本更新，核心事实未变' : '修订重评') : '新线索';
    events.push({topic, documentId, revision, fact, sources:[source], reason, priority:f.priority || '普通',
      previous, number:events.length + 1, related:related.map(e => e.number),
      judgment:[draft.decision || decisions[0], draft.thesis || '未填理由'].join(' · ')});
    return reason + '，仅在本卡留存。';
  }

  function eventLog(book, esc) {
    return book.events.map(e => `<p><b>#${e.number} ${esc(e.topic)} · ${e.reason} · ${esc(e.priority)}</b><br>
      ${esc(e.documentId || '同一性待核')} · ${esc(e.previous ? e.previous + ' → ' : '')}${esc(e.revision)} · ${esc(e.fact)}<br>
      来源 ${e.sources.map(esc).join('、')}${e.related.length ? ' · 同主题关联保留 #' + e.related.join('、#') : ''}<br>
      当时判断 · ${esc(e.judgment)}</p>`).join('');
  }

  function instant(text) {
    const m = /^(\d{4}-\d\d-\d\d)T(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d)?Z$/.exec(text);
    const ms = Date.parse(text);
    return m && Number.isFinite(ms) && new Date(ms).toISOString().startsWith(m[1]) ? ms : NaN;
  }

  function observe(book, draft) {
    const {watch, form:f} = book;
    const last = watch.at(-1);
    const at = instant(f.checkedAt), end = instant(f.expiry);
    if (!Number.isFinite(at) || !Number.isFinite(end)) return '请填写有效的 UTC 核对时点与到期时点。';
    if (!f.cause || !draft.thesis?.trim()) return '请填写研究假设和本次变化原因。';
    if (!['观察','放弃'].includes(draft.decision)) return '请先在个人结论中选择观察或放弃。';
    if (!['正常','失联'].includes(f.connection)) return '请选择手工资料源状态。';
    const offline = f.connection === '失联';
    const state = offline ? '观察中断' : draft.decision === '放弃' ? '放弃' : at >= end ? '到期' : '观察中';
    const entry = {at, time:f.checkedAt, expiry:f.expiry, state, reason:f.cause, thesis:draft.thesis,
      decision:draft.decision, lastSeen:offline ? last?.lastSeen : f.checkedAt};
    if (last && at <= last.at) return JSON.stringify(entry) === JSON.stringify(last)
      ? '同次核对已记录。' : '时点倒退或同一时点冲突，旧记录保留。';
    watch.push(entry);
    return state + ' · 已留存本次核对。';
  }

  function watchLog(book, esc) {
    return book.watch.slice().reverse().map(w => `<p><b>${w.state} · ${esc(w.time)}</b> · ${esc(w.reason)}<br>
      原判断 · ${esc(w.decision)} · ${esc(w.thesis)}<br>到期 · ${esc(w.expiry)}　
      最近正常 · ${esc(w.lastSeen || '未知')}</p>`).join('');
  }

  function summarize(f) {
    const cutoff = instant(f.cutoff);
    const sessions = (f.sessions || '').split(/[\s,，]+/);
    const times = sessions.map(instant);
    if (!Number.isFinite(cutoff) || sessions.length < 2 ||
        times.some((t,i) => !Number.isFinite(t) || t > cutoff || (i && sessions[i].slice(0,10) <= sessions[i-1].slice(0,10)))) {
      return '窗口需至少两个按日递增、且不晚于截止的 UTC 收盘时点。';
    }
    const rows = new Map();
    for (const line of (f.quotes || '').split('\n').filter(s => s.trim())) {
      const [day, available, price, flag, ...refs] = line.trim().split(/\s+/);
      const visible = instant(available);
      if (!Number.isFinite(visible)) return '可见时间不明，请核对逐行格式。';
      if (visible > cutoff) continue;
      const i = sessions.findIndex(s => s.slice(0,10) === day);
      if (i < 0) continue;
      if (rows.has(day)) return day + ' 同日多条记录，需先核对版本。';
      if (visible < times[i]) return day + ' 可见时间早于收盘。';
      if (flag !== '正常' || !refs.length) return day + ' 停牌、口径不明或来源缺失，无法形成摘要。';
      if (!/^(0|[1-9]\d{0,15})\.\d{2}$/.test(price) || price === '0.00') return day + ' 需要正数且保留两位小数。';
      rows.set(day, {price, line});
    }
    const window = sessions.map(s => rows.get(s.slice(0,10)));
    const gap = window.findIndex(r => !r);
    if (gap >= 0) return '历史不足 · 缺少 ' + sessions[gap] + ' 的可见记录。';
    const cents = row => BigInt(row.price.replace('.', ''));
    const diff = cents(window.at(-1)) - cents(window[0]);
    const abs = diff < 0n ? -diff : diff;
    return `change-v1 · 截止 ${f.cutoff} · ${sessions.length} 日 · 拆股调整收盘价（USD）
首末差额 ${diff < 0n ? '-' : ''}${abs / 100n}.${String(abs % 100n).padStart(2,'0')} USD
手工快照（收盘时点 / 原行）
${window.map((r,i) => sessions[i] + ' / ' + r.line).join('\n')}`;
  }

  function manualPanel(card, esc) {
    const book = notebook(card.key);
    const f = book.form;
    const field = (name, label, hint = '', multiline = false) => {
      const attrs = `data-field="${name}" autocomplete="off" placeholder="${hint}"`;
      const value = esc(f[name] || '');
      return `<label class="field">${label}${multiline ?
        `<textarea ${attrs} rows="4">${value}</textarea>` : `<input ${attrs} value="${value}">`}</label>`;
    };
    const button = (action, title) => `<button type="button" class="btn small primary" data-note="${action}">${title}</button>`;
    return `<section class="panel"><div class="panel-h"><h3>手工证据 · ${esc(card.row.id)}</h3><span class="badge warn">独立草案</span></div>
      <p class="muted">仅限本卡，引用手填的个人判断。不会从试排取数或启动业务。时间用 UTC，如 2025-06-30T20:00Z。</p>
      <details open><summary>线索去重与修订</summary>
        <p class="muted">同一主题仅关联。确认同一公告后再填原件 ID，版本与核心事实相同才合并来源。</p>
        <div class="grid2 even">${field('topic','主题')}${field('source','来源与定位')}
          ${field('documentId','已确认的原件 ID','未确认留空')}${field('revision','本版编号')}
          ${field('previous','上版编号','首版留空')}${select('研究优先级','priority',['普通','高','低'],f.priority)}</div>
        ${field('fact','核心事实（含期间、数字与单位）')}${button('event','核对并留存线索')}
        <div data-events role="status">${eventLog(book, esc)}</div></details>
      <details><summary>观察、失效与历史</summary>
        <p class="muted">先在个人判断中填写结论和假设。这里按独立的精确到期时点核对，失联优先标记中断。</p>
        <div class="grid2 even">${field('checkedAt','核对时点')}${field('expiry','触发条件到期时点')}
          ${select('资料源','connection',['请选择','正常','失联'],f.connection)}${field('cause','变化原因或观察条件')}</div>
        ${button('watch','记录本次观察')}<div data-watch role="status">${watchLog(book, esc)}</div></details>
      <details><summary>截止时点趋势摘要</summary>
        <p class="muted">仅填本证券手工核对过的美元拆股调整收盘价。交易日与收盘时点需自行核实。正常、停牌、未核分开标注。</p>
        ${field('cutoff','截止时点')}${field('sessions','窗口内应有的收盘时点（空格或换行分隔）','每个交易日一个 UTC 时点',true)}
        ${field('quotes','每行依次填交易日、可见时点、收盘价、状态和来源','YYYY-MM-DD 可见时点 0.00 正常 来源编号',true)}
        ${button('trend','核对时点并查看差额')}<div data-trend role="status">${esc(book.trend).replaceAll('\n','<br>')}</div></details>
    </section>`;
  }

  sections.research = (root, {boards, index, esc, go}) => {
    const cards = catalog(boards);
    root.innerHTML = `<div data-discovery><div class="panel"><div class="panel-h"><h2>个股研究卡</h2>
      <button type="button" class="btn small" data-route="opportunities">返回投资机会</button></div>
      ${notice}<label class="field">跨榜查找<input type="search" data-field="lookup" autocomplete="off"
        placeholder="输入证券代码、名称或永久 ID"></label><div data-hits></div></div><div data-detail></div></div>`;
    const view = root.querySelector('[data-discovery]');
    const hits = view.querySelector('[data-hits]');
    const detail = view.querySelector('[data-detail]');
    const pick = card => `<button type="button" class="btn small" data-card="${esc(card.key)}">
      ${esc(card.row.code)} · ${esc(card.row.name)} · ${esc(card.row.id)} · ${card.line} ${esc(card.day)}</button>`;
    function show() {
      const card = cards.get(selected);
      if (!card) {
        detail.innerHTML = `<p class="muted">${cards.size ? '搜索证券后选择期限，或从投资机会打开研究卡。' : '快照中没有可定位的证券。'}</p>`;
        return;
      }
      const other = [...cards.values()].filter(c => c.row.id === card.row.id && c !== card);
      detail.innerHTML = `<div class="panel"><div class="panel-h"><h2>${esc(card.row.code)} · ${esc(card.row.name)}</h2>
        ${followButton(card, esc)}</div>
        <p>永久 ID ${esc(card.row.id)}　${card.line} · ${esc(card.day)}</p>
        ${other.length ? '<div class="row">同一证券的其他研究卡' + other.map(pick).join('') + '</div>' : ''}</div>
        <div class="grid2 even"><div>${card.evidence.length ? evidencePanel(card, esc) : ''}
          ${manualPanel(card, esc)}</div>${editor(card, esc)}</div>`;
    }
    view.oninput = ({target}) => {
      const field = target.dataset.field;
      if (field === 'lookup') {
        const q = target.value.trim().toUpperCase();
        hits.innerHTML = '';
        detail.hidden = Boolean(q);
        if (!q) return;
        const matches = [...cards.values()].filter(c => matchesQuery(c.row, q));
        const priority = c => [c.row.id, c.row.code].some(v => v?.toUpperCase() === q) ? 0 :
          c.evidence.some(e => e.board === boards[index]) ? 1 : 2;
        matches.sort((a, b) => priority(a) - priority(b));
        hits.innerHTML = `<p role="status">${matches.length} 张匹配卡${matches.length > 12 ? '，仅列前 12 张，请缩小范围' : ''}</p>
          <div class="row">${matches.slice(0, 12).map(pick).join('')}</div>`;
        return;
      }
      if (!field || !cards.has(selected)) return;
      if (['topic','source','documentId','revision','previous','priority','fact','checkedAt','expiry','connection',
        'cause','cutoff','sessions','quotes'].includes(field)) {
        const book = notebook(selected);
        book.form[field] = target.value.trim();
        if (['cutoff','sessions','quotes'].includes(field)) {
          book.trend = '';
          detail.querySelector('[data-trend]').textContent = '输入已变动，请重新核对。';
        }
        return;
      }
      const draft = drafts.get(selected) || {};
      draft[field] = target.value;
      drafts.set(selected, draft);
      if (field === 'price') detail.querySelector('[data-validation]').textContent = priceWarning(draft);
    };
    view.onclick = ({target}) => {
      const {card, follow, route, review} = target.dataset;
      const note = target.dataset.note;
      if (note && cards.has(selected)) {
        const book = notebook(selected), draft = drafts.get(selected) || {};
        if (note === 'event') {
          const message = addEvent(book, draft);
          detail.querySelector('[data-events]').innerHTML = `<p>${message}</p>` + eventLog(book, esc);
        } else if (note === 'watch') {
          const message = observe(book, draft);
          detail.querySelector('[data-watch]').innerHTML = `<p>${message}</p>` + watchLog(book, esc);
        } else if (note === 'trend') {
          book.trend = summarize(book.form);
          detail.querySelector('[data-trend]').innerHTML = esc(book.trend).replaceAll('\n','<br>');
        }
        return;
      }
      if (route === 'opportunities' || route === 'quant/watch') return go(route);
      if (review === 'save' && cards.has(selected)) {
        const draft = drafts.get(selected) || {};
        const output = detail.querySelector('[data-reviews]');
        const {history = [], ...entry} = draft;
        if (!entry.review?.trim()) {
          output.innerHTML = '<p>请先填写重评事项。</p>' + reviewHistory(draft, esc);
          return;
        }
        draft.history = [...history, entry];
        draft.review = '';
        detail.querySelector('[data-field="review"]').value = '';
        output.innerHTML = reviewHistory(draft, esc);
        return;
      }
      if (cards.has(card)) {
        selected = card;
        hits.innerHTML = '';
        detail.hidden = false;
        view.querySelector('[data-field="lookup"]').value = '';
      } else if (cards.has(follow)) toggleFollow(follow);
      else return;
      show();
    };
    show();
  };
})();
