;(() => {
  'use strict';
  const checks = window.PortalChecks ??= {};

  // The third column of each field is an explicitly requested synthetic fixture.
  const panels = [
    ['01', '候选方法与出处', '每次留档追加一份快照。用同一方法名和上一版编号串起修订。', [
      ['name', '论文、模型或策略名称', '合成方法甲'], ['source', '原始出处与定位', '模拟论文 `2'],
      ['old', '现用版本', 'V0'], ['version', '候选版本', 'V1'],
      ['parent', '修订自（首版可空）', 'V0'], ['purpose', '拟解决的问题', '排序方向颠倒'],
    ]],
    ['02', '影响与依赖', '从变更点逐层追踪。每行写「上游 → 下游、下游」，末端写「节点 → 无」。未声明的节点按未知处理。', [
      ['start', '变更起点', '评分方向'], ['change', '版本差异', '升序改为降序'],
      ['graph', '依赖关系', '评分方向 → 选股\n选股 → 报告、历史结果\n报告 → 无\n历史结果 → 无', 'area'],
      ['api', '接口影响', '排序字段方向变化'], ['access', '数据许可与权限', '只读', ['只读','有写入','未知']],
      ['plan', '重验计划', '比对名单、报告和旧结果'],
    ]],
    ['06', '提案与审阅', '先核对 01、02、06，再记录演练意见。修改其中任一项需重新审阅。', [
      ['proof', '提案证据编号', 'E-1'], ['risk', '风险说明', '旧报告顺序可能反向'],
      ['scope', '许可数据集（逗号分隔）', 'A,B'], ['cap', '费用上限（分）', '5'],
      ['fallback', '回退方案与触发条件', '迁移异常时恢复备份甲'],
    ]],
    ['07', '只读影子差异', '两份输出均按「数量，单价分，费用分」填写整数。差值取候选减现用。前后标识应逐字相同。', [
      ['task', '同一手填任务编号', 'T-1'], ['used', '实际读取的数据集', 'A'],
      ['cost', '评估开销（分）', '3'], ['anomaly', '影子异常（无则留空）', ''],
      ['base', '现用输出三项', '10,350,2'], ['candidate', '候选输出三项', '12,351,1'],
      ['before', '原目标与账本标识（逗号分隔）', '目标甲,账本甲'], ['after', '复核后目标与账本标识', '目标甲,账本甲'],
    ]],
    ['08', '迁移与恢复', '每行填「文件/名称=摘要」或「依赖/名称=版本」。按名称核对缺失、多余和内容变化，只比较手填值。', [
      ['live', '现用位置标识', '主区'], ['copy', '隔离副本位置标识', '副本甲'],
      ['activeBefore', '现用状态迁移前摘要', '原状态甲'], ['activeAfter', '现用状态迁移后摘要', '原状态甲'],
      ['backup', '备份清单', '文件/状态=abc\n依赖/策略=rev1', 'area'],
      ['restored', '恢复副本清单', '依赖/策略=rev1\n文件/状态=abc', 'area'],
      ['steps', '状态格式及迁移步骤', 'JSON，先复制再转换并复核'], ['irreversible', '不可逆范围（无则留空）', ''],
    ]],
    ['09', '数据、信号与表现漂移', '两个窗口各填一行。顺序为总数、缺失数、评分样本数、均分、表现样本数、平均净表现（基点）。样本数为零时均值填 - 。绝对变化达到阈值即提示。', [
      ['field', '缺失字段名', '毛利'], ['minimum', '每窗最少样本数', '20'],
      ['past', '历史窗口六项', '100,2,98,50,90,10'], ['now', '当前窗口六项', '100,3,97,51,92,11'],
      ['thresholds', '变化阈值（百分点，分，基点）', '5,4,3'],
    ]],
    ['10', '问题复验与关闭', '记录原失败案例、修复和独立复验。仅自评或换案例，问题仍未解决。', [
      ['issue', '原失败案例编号', 'BUG-1'], ['failure', '错误、影响与原证据', '顺序反向，名单错误，E0'],
      ['owner', '问题负责人', '甲'], ['editor', '修复人', '乙'],
      ['fix', '修复措施', '修正排序方向'], ['retest', '复验案例编号', 'BUG-1'],
      ['tester', '独立复验人', '丙'], ['result', '原例复验结果', '符合预期', ['未复验','仍失败','符合预期']],
      ['receipt', '复验证据编号', 'CHECK-1'],
    ]],
    ['11', '切换、停用与退役', '核对旧结果是否仍指向原版本，以及新任务将使用的版本。停用或退役时，新任务版本留空。', [
      ['action', '演练动作', '切换', ['切换','停用','退役']], ['window', '切换窗口说明', '样例窗口 W1'],
      ['migration', '迁移情况', '成功', ['未验证','成功','失败']], ['restoreRef', '恢复或停用依据', '演练单 D1'],
      ['oldRef', '旧结果编号与出处', 'R0 · 样例归档甲'], ['linked', '旧结果追溯版本', 'V0'],
      ['next', '新任务指向版本', 'V1'], ['stop', '停用方案', '停止分配新任务，保留旧档'],
    ]],
  ];
  const examples = [
    ['完整合成示例', {}, '11'],
    ['反例 · 未知依赖', {graph: '评分方向 → 选股\n选股 → 评分方向、外部报告'}, '02'],
    ['反例 · 越界', {cost:'6', used:'A,C'}, '07'],
    ['反例 · 漂移', {now:'100,28,8,35,90,6'}, '09'],
    ['反例 · 复验失败', {result:'仍失败'}, '10'],
    ['反例 · 迁移失败', {migration:'失败', next:''}, '11'],
    ['反例 · 无法恢复', {migration:'失败', next:'', restored:'文件/状态=xyz\n依赖/策略=rev2'}, '08'],
  ];
  const fields = panels.flatMap(p => p[3]);
  const proposalKeys = panels.slice(0, 3).flatMap(p => p[3].map(f => f[0]));
  const parts = value => value.split(/[,，、]/).map(s => s.trim());
  const count = s => /^\d+$/.test(s) && Number.isSafeInteger(+s);

  function impact(data) {
    const edges = new Map(), unknown = [], seen = new Set();
    for (const line of data.graph.split('\n')) {
      if (!line.trim()) continue;
      const [from, to, extra] = line.split(/→|->/).map(x => x.trim());
      if (!from || !to || extra !== undefined || edges.has(from) || parts(to).includes(''))
        return [false, '依赖行无效或重复 · ' + line];
      edges.set(from, to === '无' ? [] : parts(to));
    }
    if (!data.start) return [false, '请指定变更起点。'];
    const queue = new Set([data.start]);
    for (const node of queue) {
      if (!edges.has(node)) unknown.push(node);
      else {
        seen.add(node);
        for (const child of edges.get(node)) queue.add(child);
      }
    }
    const pending = [];
    if (unknown.length) pending.push('未知依赖 · ' + unknown.join('、'));
    if (data.access !== '只读') pending.push('许可或权限待核');
    if (!count(data.cap)) pending.push('费用上限待核');
    if (!data.api || !data.plan || !data.change) pending.push('缺接口、差异或重验计划');
    return [!pending.length, '重验范围 · ' + ([...seen].join('、') || '待查') + '。' + pending.join('。')];
  }

  function shadow(d, reviewed) {
    const gaps = [];
    if (!reviewed) gaps.push('提案未获本次演练同意');
    if (!d.task || d.access !== '只读') gaps.push('缺只读任务');
    if (!count(d.cost) || !count(d.cap) || +d.cost > +d.cap) gaps.push('开销无效或超限');
    if (parts(d.used).some(x => !x || !parts(d.scope).includes(x))) gaps.push('数据越界或未填');
    const before = parts(d.before), after = parts(d.after);
    if (before.length !== 2 || after.length !== 2 || before.some((x,i) => !x || x !== after[i]))
      gaps.push('目标或账本缺失或变化');
    if (gaps.length) return [false, '停止比较 · ' + gaps.join('、')];
    const a = parts(d.base), b = parts(d.candidate);
    if ([a,b].some(values => values.length !== 3 || !values.every(count) || +values[1] === 0))
      return [false, '请填三项非负整数，单价必须大于零。'];
    const delta = ['数量','单价分','费用分'].map((label,i) => label + ' ' + (b[i] - a[i])).join('，');
    return [!d.anomaly, d.task + ' 差异 · ' + delta + (d.anomaly ? '。异常待查 · ' + d.anomaly : '。仅限样例')];
  }

  function manifest(source) {
    const map = new Map();
    for (const line of source.split('\n')) {
      if (!line.trim()) continue;
      const [key, value, extra] = line.split('=').map(s => s.trim());
      if (!/^(文件|依赖)\/\S/.test(key) || !value || extra !== undefined || map.has(key)) return null;
      map.set(key, value);
    }
    return map;
  }

  function recovery(d) {
    if (!d.live || !d.copy || d.live === d.copy || !d.activeBefore || d.activeBefore !== d.activeAfter)
      return [false, '停止 · 未隔离副本或现用状态发生变化'];
    const a = manifest(d.backup), b = manifest(d.restored);
    if (!a || !b || !['文件/', '依赖/'].every(prefix => [...a.keys()].some(k => k.startsWith(prefix))))
      return [false, '核对文件及依赖清单，名称不可重复，摘要不可空。'];
    const issues = [];
    for (const k of new Set([...a.keys(), ...b.keys()])) {
      if (a.get(k) !== b.get(k)) issues.push(k + (!a.has(k) ? ' 多余' : !b.has(k) ? ' 缺失' : ' 内容不同'));
    }
    if (d.irreversible) issues.push('不可逆 · ' + d.irreversible);
    if (!d.steps || !d.fallback || !d.restoreRef) issues.push('缺迁移步骤、回退条件或恢复依据');
    return issues.length ? [false, '只能停用，不能回滚 · ' + issues.join('、')] :
      [true, '手填清单相符 · ' + a.size + ' 项。仅具备演练回退条件'];
  }

  // Up to six decimal places. Compare ratios by cross multiplication, before display rounding.
  function fixed(s) {
    if (!/^-?\d{1,12}(?:\.\d{1,6})?$/.test(s)) return null;
    const [whole, fraction = ''] = s.split('.');
    return BigInt(whole + fraction.padEnd(6, '0'));
  }
  function drift(d) {
    const thresholds = parts(d.thresholds).map(fixed);
    if (!d.field || !count(d.minimum) || !+d.minimum || thresholds.length !== 3 || thresholds.some(t => !t || t < 0n))
      return [false, '请填字段名、最少样本正整数、三项正阈值（最多六位小数）。'];
    const windows = [d.past, d.now].map(parts);
    for (const row of windows) {
      if (row.length !== 6 || ![0,1,2,4].every(i => count(row[i]) && +row[i] <= +row[0]) || !+row[0] ||
          [2,4].some(i => +row[i] ? fixed(row[i+1]) === null : row[i+1] !== '-'))
        return [false, '窗口格式有误，请核对六项、分母、样本数及均值。'];
    }
    const [a,b] = windows;
    let clear = true;
    const report = [d.field + '缺失率', '评分', '净表现'].map((label,i) => {
      const pos = i * 2;
      if (Math.min(+a[pos], +b[pos]) < +d.minimum) {
        clear = false;
        return label + '样本不足';
      }
      const den = i ? 1n : BigInt(a[0]) * BigInt(b[0]);
      const delta = i ? fixed(b[pos+1]) - fixed(a[pos+1]) :
        (BigInt(b[1]) * BigInt(a[0]) - BigInt(a[1]) * BigInt(b[0])) * 100000000n;
      const alert = (delta < 0n ? -delta : delta) >= thresholds[i] * den;
      if (alert) clear = false;
      const amount = Number(delta) / Number(den) / 1e6;
      return label + '变化 ' + Number(amount.toPrecision(7)) + [' 个百分点',' 分',' 基点'][i] + (alert ? '，漂移待查' : '');
    });
    return [clear, report.join('。') + '。不据此判断因子失效。'];
  }

  function closure(d) {
    const gaps = [];
    if (!d.issue || !d.failure || !d.fix || !d.owner || !d.editor) gaps.push('缺原例、责任或修复说明');
    if (d.issue !== d.retest) gaps.push('复验案例不符');
    if (!d.tester || [d.editor,d.owner].includes(d.tester)) gaps.push('缺独立复验人');
    if (d.result !== '符合预期') gaps.push('原例' + (d.result || '待复验'));
    if (!d.receipt) gaps.push('缺复验证据');
    return gaps.length ? [false, '未解决 · ' + gaps.join('、')] : [true, '仅演练可关闭 · ' + d.issue + ' / ' + d.receipt];
  }

  function cutover(d, checks) {
    const trace = '旧结果 ' + (d.oldRef || '未填') + ' → ' + (d.linked || '未知') + '。';
    if (!d.oldRef || !d.old || d.linked !== d.old) return [false, trace + '旧版追溯不符，停止。'];
    if (!d.stop || !d.window || !d.restoreRef) return [false, trace + '缺切换窗口、停用方案或恢复依据。'];
    if (d.action === '停用' || d.action === '退役') {
      if (d.next) return [false, trace + '仍有新任务指向，请先核对。'];
      return [true, trace + '演练' + d.action + '，不再分配新任务。依据 ' + d.restoreRef];
    }
    if (d.migration === '失败') {
      if (d.next) return [false, trace + '迁移失败，停止新任务。'];
      return [false, trace + (checks['08'][0] ? '模拟回退至 ' + d.old + ' · ' + d.restoreRef : '不能回滚，须停用')];
    }
    const pending = Object.keys(checks).filter(k => !checks[k][0]);
    if (pending.length) return [false, trace + '暂缓切换 · 复核 ' + pending.join('、')];
    if (d.action !== '切换' || d.migration !== '成功' || d.next !== d.version)
      return [false, trace + '迁移未验证或新任务版本不符。'];
    return [true, trace + '演练切换 · 新任务 → ' + d.next + '。未实际采用'];
  }

  checks.evolution = (root, {esc}) => {
    const get = key => root.querySelector(`[data-method="${key}"]`);
    const button = (id, label) => `<button type="button" class="btn small" data-method="${id}">${label}</button>`;
    const field = ([key, label,, type]) => {
      const attrs = `data-method="${key}" autocomplete="off"`;
      const input = type === 'area' ? `<textarea ${attrs}></textarea>` : Array.isArray(type)
        ? `<select ${attrs}><option value="">未填</option>${type.map(s => `<option>${s}</option>`).join('')}</select>`
        : `<input ${attrs}>`;
      return `<label class="field">${label}${input}</label>`;
    };
    root.innerHTML = `<section class="panel">
      <div class="panel-h"><h2>方法变更 · 隔离核对</h2><span class="badge warn">无授权效力</span></div>
      <p class="muted">仅核对手填内容，不读取账户或运行任务。点示例会替换输入并预置合成审阅意见。离开页面后记录清空。</p>
      <div class="row">${examples.map(([label],i) => button('example'+i,label)).join('')}${button('blank','清空输入')}</div>
      <p data-method="mode"></p>
      <p role="status" data-method="summary"></p>
      ${panels.map(([id,title,note,items]) => `<details class="block" data-method="panel${id}">
        <summary>S08-${id} · ${title}　<span class="muted" data-method="badge${id}"></span></summary>
        <p class="muted">${note}</p><div class="grid2 even">${items.map(field).join('')}</div>
        ${id === '06' ? `<div class="row">${button('agree','演练同意当前提案')}${button('reject','演练拒绝当前提案')}${button('revoke','撤回演练意见')}</div>` : ''}
        <p data-method="out${id}"></p></details>`).join('')}
      <div class="row">${button('save','留存本次核对快照')}${button('reset','清空本页演练记录')}</div>
      <details class="dt" data-method="journal"><summary>候选、意见与复验记录</summary><div data-method="history"></div></details>
    </section>`;
    let decision = null, mode = '手填', entries = 0;
    const read = () => Object.fromEntries(fields.map(([k]) => [k, get(k).value.trim()]));
    const binding = d => JSON.stringify(proposalKeys.map(k => d[k]));
    function render() {
      const d = read(), states = {};
      const missing = ['name','source','old','version','purpose'].filter(k => !d[k]).map(k => fields.find(f => f[0] === k)[1]);
      if (d.version && [d.old,d.parent].includes(d.version)) missing.push('版本与现用或父版重复');
      states['01'] = [!missing.length, missing.length ? '未核实 · ' + missing.join('、') :
        `${d.name} · ${d.parent || '首版'} → ${d.version} · 出处仅手录，未外部核实`];
      states['02'] = impact(d);
      const ready = states['01'][0] && states['02'][0] && d.proof && d.risk && d.fallback && parts(d.scope).every(Boolean);
      const bound = decision?.key === binding(d);
      const review = bound && (ready || decision.label !== '演练同意') ? decision.label : '待审';
      states['06'] = [!!ready && review === '演练同意', review + ' · ' + (d.version || '缺版本') +
        (ready ? '，仅对该版、范围和变更有效' : '。待补前置、证据、风险、范围或回退方案')];
      states['07'] = shadow(d, states['06'][0]);
      states['08'] = recovery(d);
      states['09'] = drift(d);
      states['10'] = closure(d);
      states['11'] = cutover(d, states);
      get('mode').textContent = mode + ' · 本页核对，所有意见均为演练';
      get('summary').textContent = states['11'][1];
      for (const [id] of panels) {
        const [ok, message] = states[id];
        get('badge'+id).textContent = ok ? '已核对输入' : '需查看';
        get('out'+id).textContent = message;
      }
      return {d, states, ready};
    }

    function record(action) {
      const {d, states} = render();
      const title = [++entries, mode, action, d.name, d.version, states['06'][1]].map(esc).join(' · ');
      const history = get('history');
      history.innerHTML = `<details class="dt"><summary>${title}</summary>
        ${panels.map(([id,name,,items]) => `<h3>${name}</h3><p>${esc(states[id][1])}</p>
          <dl class="kv">${items.map(([k,label]) => `<dt>${label}</dt><dd>${esc(d[k] || '未填').replaceAll('\n','<br>')}</dd>`).join('')}</dl>`).join('')}
        </details>` + history.innerHTML;
      get('journal').open = true;
    }

    function load(example) {
      const [label, overrides, focus] = example || ['', {}, '01'];
      for (const [key,,value] of fields) get(key).value = example ? overrides[key] ?? value : '';
      for (const [id] of panels) get('panel'+id).open = focus === id;
      mode = example ? '合成示例 · ' + label : '手填';
      decision = example ? {key: binding(read()), label:'演练同意'} : null;
      get('journal').open = false;
      render();
    }
    for (const [k] of fields) {
      get(k).oninput = get(k).onchange = () => {
        if (mode.startsWith('合成示例')) mode = '合成示例已编辑';
        render();
      };
    }
    examples.forEach((example, i) => { get('example'+i).onclick = () => load(example); });
    for (const [id,label] of [['agree','演练同意'],['reject','演练拒绝'],['revoke','演练撤回']]) {
      get(id).onclick = () => {
        if (id === 'agree' && !render().ready) {
          get('out06').textContent = '无法记录同意 · 请先补齐 01、02、06 并解决未知依赖。';
          return;
        }
        decision = {key: binding(read()), label};
        record(label);
      };
    }
    get('save').onclick = () => record('核对快照');
    get('blank').onclick = () => load();
    get('reset').onclick = () => {
      entries = 0;
      get('history').innerHTML = '';
      load();
    };
    load();
  };
})();
