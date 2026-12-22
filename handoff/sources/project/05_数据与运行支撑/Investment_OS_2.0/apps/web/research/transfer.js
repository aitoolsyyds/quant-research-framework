;(() => {
  'use strict';
  const targets = ['01', '02', '03', '04', 'Portal'];
  const counts = ['sent', 'received', 'recorded_accepted', 'consumed', 'rejected', 'invalid'];
  const count = n => Number.isSafeInteger(n) && n >= 0;

  function valid(row) {
    return row && counts.every(k => count(row[k])) && typeof row.verified === 'boolean' &&
      row.recorded_accepted === row.consumed + row.invalid &&
      row.recorded_accepted <= Math.min(row.sent, row.received) &&
      (row.sent > 0 || !(row.received || row.rejected)) && (!row.verified || row.consumed > 0);
  }

  function gap(row) {
    if (!valid(row)) return '记录缺失或不一致，待核对';
    if (!row.sent) return '缺发送记录';
    if (!row.received) return '缺有效收件';
    if (!row.recorded_accepted) return '缺接收端签收';
    if (!row.consumed) return '缺有效消费链';
    const source = row.verified ? '独立来源已匹配' : '缺独立来源匹配';
    return row.sent > row.recorded_accepted ? source + '，另有发送未签收' : source;
  }

  function real(control, esc) {
    const check = control?.status === 'ok' && control.read_only === true && control.checks?.['D00-10'];
    const parties = targets.map(id => check?.parties?.[id]);
    const same = check?.same_snapshot;
    const verified = parties.filter(p => p?.verified === true).length;
    const consistent = check?.required === targets.length && count(same) && parties.every(valid) &&
      same <= verified && Boolean(same) === Boolean(verified) &&
      (same === targets.length ? check.status === 'verified' && !check.reason :
        check.status === 'unverified' && !(same && check.reason === 'missing_verifier'));
    const coverage = consistent ? same + ' / 5' : '待核对';
    let note = '缺少完整一致的总控记录，无法确认同批覆盖。';
    if (consistent) {
      note = same === 5 ? '五方独立来源匹配同一快照。' :
        check.reason === 'missing_verifier' ? '缺独立核验来源，消费记录不能计作同批。' :
          '收发证据不齐或批次不一致，请核对各方原件。';
    }
    const rows = parties.map((p, i) => {
      const value = k => count(p?.[k]) ? p[k] : '—';
      return `<div class="kv"><b>${targets[i]} · ${gap(p)}</b>
        <span>发送 ${value('sent')}　接收 ${value('received')}　登记签收 ${value('recorded_accepted')}　实际消费 ${value('consumed')}　拒收 ${value('rejected')}　无效链 ${value('invalid')}</span></div>`;
    }).join('');
    const time = check && typeof control.as_of === 'string' ? esc(control.as_of) : '未知';
    return `<summary>板块交接 · 同批 ${coverage} · 查看缺口与演练</summary>
      <p><b>05 → 五方 · 只读</b>　${note}</p>${rows}
      <p class="muted">总控时点 ${time}。各方为累计记录，拒收可与成功记录并存。同批取独立核验后最大一组，须匹配生产运行、协议版本、截止时点、来源和快照内容。接口未列批次成员。交接结果不授予运行权限。</p>`;
  }

  // The last stage is the independent comparison, separate from chain replay.
  const stages = ['发送', '接收', '登记签收', '消费复核', '来源匹配'];
  const cases = {
    normal: ['正常', 5, ''],
    none: ['未发送', 0, '查 05 原始产物与发送记录。'],
    offline: ['发送后失联', 1, '结果未知，按原交接号查收件记录，勿重复派发。'],
    version: ['协议 0.9.0', 1, '收件拒绝，协议应为 1.0.0。'],
    route: ['错批收件', 1, '交接号不符，拒收并核对原批次和接收方。'],
    digest: ['收件摘要不符', 1, '拒收，核对原包及摘要。'],
    duplicate: ['同号同内容重复', 5, '复用原回执，只计一次。'],
    conflict: ['同号不同内容', 1, '拒收冲突件，保留原件并核对交接号。'],
    inbox: ['仅收件', 2, '缺接收端回执，核对独立运行。'],
    reject: ['接收端拒收', 2, '保留拒收原因，修正后另核接收端回执。'],
    invalid: ['已签收但未证实消费', 3, '核对接收运行的输入摘要、回执产物和事件顺序。'],
    origin: ['缺独立匹配', 4, '消费链可复核，仍缺该方独立摘要匹配。']
  };

  function rehearsal(root, esc) {
    const field = name => root.querySelector('[data-' + name + ']');
    const party = field('party'), batch = field('batch'), rule = field('rule'), scenario = field('scenario');
    const initial = () => ({batch:'A', rule:'v1', scenario:'normal'});
    const samples = new Map();
    function draw(message = '') {
      const groups = new Map();
      const rows = targets.map(id => {
        const sample = samples.get(id);
        const [label, n, hint] = cases[sample.scenario];
        const key = sample.batch + ' / ' + sample.rule;
        if (n === stages.length) groups.set(key, (groups.get(key) || 0) + 1);
        const trail = stages.slice(0, n).join(' → ') || '尚无记录';
        return `<p><b>${id} · ${esc(key)} · ${label}</b>　${trail}　${hint}</p>`;
      });
      const best = Math.max(0, ...groups.values());
      field('result').innerHTML = `<b>演练同批最多 ${best} / 5</b>　${groups.size > 1 ? '批次或规则版本不同，分组核对。' : ''}${esc(message)}${rows.join('')}`;
    }
    function select() {
      const sample = samples.get(party.value);
      batch.value = sample.batch;
      rule.value = sample.rule;
      scenario.value = sample.scenario;
    }
    party.onchange = select;
    batch.onchange = rule.onchange = scenario.onchange = () => {
      samples.set(party.value, {batch:batch.value, rule:rule.value, scenario:scenario.value});
      draw();
    };
    field('restore').onclick = () => {
      const prior = samples.get(party.value);
      samples.set(party.value, initial());
      select();
      draw(`演练 ${party.value} 原为 ${prior.batch} / ${prior.rule} · ${cases[prior.scenario][0]}，现按 A / v1 完整样例复核。`);
    };
    function reset() {
      for (const id of targets) samples.set(id, initial());
      party.value = targets[0];
      select();
      draw();
    }
    field('reset').onclick = reset;
    reset();
  }

  window.PortalTransfer = (root, {esc}, control) => {
    const options = values => values.map(v => `<option>${v}</option>`).join('');
    root.innerHTML = `<details class="feature">${real(control, esc)}
      <details><summary>手工演练 · 仅虚构样例</summary>
        <fieldset><legend>隔离演练 · 仅本次显示，不保存</legend>
          <p>选择接收方，改变一项观察差异。默认同批 A、规则 v1、协议 1.0.0，生产运行、截止时点、来源与其余快照字段固定。不会发送、签收或恢复真实任务。</p>
          <div class="row">
            <label>接收方<select data-party>${options(targets)}</select></label>
            <label>快照批次<select data-batch>${options(['A','B'])}</select></label>
            <label>规则版本<select data-rule>${options(['v1','v2'])}</select></label>
            <label>交接情景<select data-scenario>${Object.entries(cases).map(([k,[label]]) => `<option value="${k}">${label}</option>`).join('')}</select></label>
            <button type="button" class="btn" data-restore>模拟本方恢复</button>
            <button type="button" class="btn" data-reset>重置演练</button>
          </div>
          <div data-result role="status"></div>
        </fieldset>
      </details></details>`;
    rehearsal(root, esc);
  };
})();
