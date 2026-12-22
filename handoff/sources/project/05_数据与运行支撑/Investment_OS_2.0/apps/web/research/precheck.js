;(() => {
  'use strict';
  const scopes = ['研究核对', '资料整理'];
  const amounts = [
    ['limit', '预算上限', '100.00'], ['used', '已用', '60.00'],
    ['pending', '已有在途（不含下方演练）', '15.00'], ['cost', '本次最高费用', '25.00'],
    ['max', '授权单次上限', '30.00']
  ];
  const groups = [
    ['授权范围与版本', [
      ['decision', '样例授权状态', ['未核实', '有效', '已撤回', '已拒绝']],
      ['scope', '允许范围', scopes], ['request', '请求范围', [...scopes, '交易']],
      ['version', '授权绑定版本', 'v1'], ['requested', '任务版本', 'v1'],
      ['revision', '最新授权修订号', '1'], ['pinned', '任务引用修订号', '1']
    ]],
    ['预算 · 美元', [
      ['quota', '额度状态', ['可用', '已耗尽', '未知']], ...amounts
    ]],
    ['时点与任务', [
      ['start', '生效时间（UTC）', '2026-01-01T00:00'],
      ['end', '到期时间（UTC）', '2026-02-01T00:00'],
      ['at', '核对时间（UTC）', '2026-01-15T12:00'],
      ['key', '业务编号（重送沿用原号）', 'DEMO-01'],
      ['deps', '前置依赖', ['全部成功', '无依赖', '未完成', '失败', '未知']],
      ['prior', '同一任务的上次动作', ['无历史', '结果未知', '在途', '已完成']]
    ]]
  ];
  const maxInt = 9223372036854775807n;
  const money = n => (n / 100n) + '.' + String(n % 100n).padStart(2, '0');
  const integer = s => /^[1-9]\d{0,18}$/.test(s) && BigInt(s) <= maxInt;
  function cents(s) {
    if (!/^\d{1,17}(?:\.\d{1,2})?$/.test(s)) return null;
    const [whole, fraction = ''] = s.split('.');
    const value = BigInt(whole + fraction.padEnd(2, '0'));
    return value <= maxInt ? value : null;
  }
  function utc(s) {
    if (!/^\d{4}-\d\d-\d\dT\d\d:\d\d$/.test(s) || s.startsWith('0000')) return NaN;
    const iso = s + ':00.000Z', date = new Date(iso);
    return Number.isFinite(+date) && date.toISOString() === iso ? +date : NaN;
  }

  function check(v, held) {
    const issues = [];
    if (v.prior !== '无历史') issues.push(v.prior === '已完成' ? '已完成，沿用原回执，不重送'
      : '上次动作在途或结果未知，先查原编号和回执，禁止重送');
    if (!['无依赖', '全部成功'].includes(v.deps)) issues.push('依赖' + (v.deps || '未知') + '，需先核对前置结果');
    if (v.decision !== '有效') issues.push('样例授权' + (v.decision || '未核实'));
    if (!scopes.includes(v.scope) || v.scope !== v.request) issues.push('请求超出授权范围');
    if (!v.version.trim() || v.version.trim() !== v.version || v.version !== v.requested) issues.push('版本缺失或不匹配');
    if (!integer(v.revision) || v.pinned !== v.revision) issues.push('授权修订号需为一致的正整数');
    const start = utc(v.start), end = utc(v.end), at = utc(v.at);
    if (![start,end,at].every(Number.isFinite)) issues.push('请填完整有效的 UTC 时间，精确到分钟');
    else if (end <= start) issues.push('到期时间须晚于生效时间');
    else if (at < start) issues.push('授权尚未生效');
    else if (at >= end) issues.push('授权已到期');
    if (v.quota !== '可用') issues.push('额度' + (v.quota || '未知'));
    const values = {}, invalid = [];
    for (const [id,label] of amounts) {
      values[id] = cents(v[id]);
      if (values[id] === null) invalid.push(label);
    }
    const {limit,used,pending,cost,max} = values;
    const key = v.key.trim(), previous = held.records.get(key);
    const signature = JSON.stringify([v.request,v.requested,v.pinned,String(cost)]);
    if (!key || key !== v.key) issues.push('需填写无首尾空格的业务编号');
    if (previous) issues.push(previous === signature ? '同号重送，沿用原记录，不重复占用' : '同号任务内容冲突，核对原记录，不新增占用');
    let balance = '预算待核对';
    if (invalid.length) issues.push(invalid.join('、') + ' 应为非负金额，最多两位小数');
    else {
      if (cost > max) issues.push('本次费用超过授权单次上限');
      const replay = previous || v.prior !== '无历史';
      const total = used + pending + held.total + (replay ? 0n : cost);
      const left = limit - total;
      balance = (replay ? '本次不追加 · ' : '') + '预计合计 $' + money(total) +
        (left < 0n ? ' · 超出 $' + money(-left) : ' · 余额 $' + money(left));
      if (left < 0n) issues.push('超出预算上限');
    }
    return {issues, balance, key, signature, cost};
  }

  function field([id,label,sample]) {
    const attrs = 'data-precheck="' + id + '" autocomplete="off"';
    const type = amounts.some(([key]) => key === id) ? 'inputmode="decimal"' :
      ['start','end','at'].includes(id) ? 'type="datetime-local"' : 'maxlength="1024"';
    return '<label>' + label + (Array.isArray(sample)
      ? '<select ' + attrs + '>' + sample.map(s => '<option>' + s + '</option>').join('') + '</select>'
      : '<input ' + attrs + ' ' + type + ' value="' + sample + '">') + '</label>';
  }

  window.PortalPrecheck = (root, {esc}) => {
    root.innerHTML = '<details class="panel"><summary>任务预检 · 隔离演练</summary>' +
      '<p>仅用虚构数据。手填结果不保存，不签发授权，不派发任务。时间含生效、不含到期。</p>' +
      '<div class="checks">' + groups.map(([title,fields]) => '<article><b>' + title + '</b>' +
        fields.map(field).join('') + '</article>').join('') + '</div>' +
      '<div role="status" aria-live="polite" data-result></div><div class="row">' +
      '<button type="button" class="btn small" data-hold>模拟占用本次预算</button>' +
      '<button type="button" class="btn small" data-reset>清空占用并恢复示例</button></div></details>';
    const panel = root.querySelector('details'), output = panel.querySelector('[data-result]');
    const hold = panel.querySelector('[data-hold]'), fields = [...panel.querySelectorAll('[data-precheck]')];
    const held = {records: new Map(), total: 0n};
    function draw(reserve = false) {
      const inputs = Object.fromEntries(fields.map(el => [el.dataset.precheck, el.value]));
      const {issues, balance, key, signature, cost} = check(inputs, held);
      const added = reserve && !issues.length;
      if (added) {
        held.records.set(key, signature);
        held.total += cost;
      }
      hold.disabled = added || !!issues.length;
      const status = added ? '已模拟占用，同号不重复计入' : issues.length ? '演练拦截' : '演练条件相符';
      output.innerHTML = '<p><span class="badge ' + (issues.length ? 'warn' : 'info') + '">' + status +
        '</span> ' + esc(balance) + ' · 演练占用 ' + held.records.size + ' 笔 / $' + money(held.total) + '</p>' +
        (issues.length ? '<ul>' + issues.map(s => '<li>' + esc(s) + '</li>').join('') + '</ul>' : '') +
        '<small>仅本页试算，不代表真实授权或执行。</small>';
    }
    panel.oninput = panel.onchange = () => draw();
    hold.onclick = () => draw(true);
    panel.querySelector('[data-reset]').onclick = () => {
      held.records.clear();
      held.total = 0n;
      for (const el of fields) el.value = el.defaultValue ?? el.options[0].value;
      draw();
    };
    draw();
  };
})();
