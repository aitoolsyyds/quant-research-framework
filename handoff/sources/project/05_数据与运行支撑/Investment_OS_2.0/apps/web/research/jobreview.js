;(() => {
  'use strict';
  const states = {queued:'排队中', running:'运行中', not_started:'未启动', interrupted:'已中断',
    succeeded:'成功', failed:'失败', cancelled:'已取消'};
  const bindings = {missing:'缺失', matched:'一致', mismatch:'不符'};
  const sources = {unverified:'待核对', unavailable:'暂不可查', matched:'一致', conflict:'冲突'};
  const manifests = {verified:'已核对清单，原件逐项核验', missing_host_digest:'主机未提供独立摘要',
    invalid:'清单无效或已失效', isolated:'隔离演练'};
  const work = {present:'存在', absent:'未见', unsafe:'路径异常'};
  const effects = {observed:'独立记录显示已有影响', none_observed:'独立记录未见影响，仍需复核'};
  const pending = new WeakMap();

  window.PortalJobReview = async (root, {esc}) => {
    const token = {};
    pending.set(root, token);
    const stale = () => root.isConnected === false || pending.get(root) !== token;
    root.textContent = '正在核对研究作业…';
    try {
      const data = await readDesk('job-review');
      if (stale()) return;
      if (data.status !== 'ok' || !Array.isArray(data.jobs) || data.total !== data.jobs.length) throw Error();
      root.innerHTML = `<div class="panel-h"><h2>研究作业 · 只读</h2>
        <span class="badge warn">结果未明 ${esc(data.unknown_outcomes)} · 缺绑定 ${esc(data.missing)} · 不符 ${esc(data.mismatch)}</span></div>
        <p>${esc(manifests[data.manifest] || '来源待核对')}。恢复须另查授权、来源、运行环境与队列。结果未明禁止重发。</p>
        <div class="row"><input type="search" aria-label="查作业" placeholder="编号、操作或原因">
          <select aria-label="作业状态"><option value="">全部状态</option><option value="unknown">结果未明</option>
          ${Object.entries(states).map(([k,v]) => `<option value="${k}">${v}</option>`).join('')}</select>
          <select aria-label="输入核对" data-binding><option value="">全部绑定</option>
          <option value="missing">缺绑定</option><option value="mismatch">绑定不符</option>
          <option value="matched">绑定一致</option><option value="pending">独立来源待核</option></select>
          <span role="status"></span></div>
        <div class="table-wrap"><table><thead><tr><th>作业 · 展开核对</th><th>原状态</th>
        <th>输入绑定</th><th>独立来源</th><th>恢复前核对</th></tr></thead><tbody></tbody></table></div>`;
      const query = root.querySelector('input'), state = root.querySelector('select');
      const binding = root.querySelector('[data-binding]');
      function render(job) {
        const detail = job.outcome_unknown ? `<p>${esc(effects[job.effect] || '尚缺独立执行凭证')}。
          同输入另有 ${esc(job.other_successes)} 条成功记录，不能替代原编号的回执。</p>` : '';
        return `<tr><td><details><summary>${esc(job.label)} · ${esc(job.id.slice(0,8))}</summary>
          <p>${esc(job.operation)}<br>${esc(job.id)}<br>启动时间 ${esc(job.started_at || '未记录')}
          · 耗时 ${job.elapsed_seconds == null ? '待核' : esc(job.elapsed_seconds) + ' 秒'}<br>
          工作目录 ${esc(work[job.work])} · 产物或摘要 ${job.artifact ? '有记录' : '未见'}</p>
          ${detail}<p>${job.checks.map(s => esc(s)).join('<br>')}</p></details></td>
          <td>${esc(states[job.status])} ${esc(job.reason)}${job.outcome_unknown ? '<br><strong>结果未明</strong>' : ''}</td>
          <td>${esc(bindings[job.binding])}</td><td>${esc(sources[job.source])}</td>
          <td>${esc(job.checks[0] || '仍须人工核验')}</td></tr>`;
      }
      function draw() {
        const term = query.value.trim().toLowerCase();
        const rows = data.jobs.filter(j =>
          (!state.value || (state.value === 'unknown' ? j.outcome_unknown : j.status === state.value)) &&
          (!binding.value || (binding.value === 'pending' ? j.source !== 'matched' : j.binding === binding.value)) &&
          [j.id,j.label,j.operation,j.reason].join(' ').toLowerCase().includes(term));
        root.querySelector('[role=status]').textContent = `${rows.length} / ${data.total} 条`;
        root.querySelector('tbody').innerHTML = rows.map(render).join('') ||
          `<tr><td colspan="5">${data.total ? '没有匹配的作业' : '暂无作业记录'}</td></tr>`;
      }
      query.oninput = state.onchange = binding.onchange = draw;
      draw();
    } catch {
      if (!stale()) root.innerHTML = '<p role="alert">作业库暂不可核对，请检查外盘与只读服务。</p>';
    }
  };
})();
