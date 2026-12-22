;(() => {
  'use strict';
  const sections = window.PortalSections ??= {};
  const labels = {F:'已知错误未修', E:'冲突', G:'应有缺失', P:'未核实', D:'独立证据不足',
    B:'修正后复核', C:'不适用', A:'独立核实'};
  const uses = new Map([['MOM12_1','12–1 月动量'], ['GP_AT','毛利 / 总资产'], ['ROC10','10 日涨跌'],
    ['NATR14','波动参考'], ['RETURN_LABELS','收益标签']]);
  const codes = ['Q01', 'B07', 'A07', 'Q21'];
  const num = n => Number.isSafeInteger(n) && n >= 0 ? n.toLocaleString('en-US') : '未知';
  const time = value => typeof value === 'string' && Number.isFinite(Date.parse(value))
    ? new Date(value).toISOString().slice(0, 19).replace('T', ' ') + ' UTC' : '时间未知';
  const missing = code => `<p class="badge warn">${code} 回执缺失或未通过校验，结果未知</p>`;

  function coverage(q, data, esc) {
    if (!q || !Array.isArray(q.tables) || q.tables.length !== data.tables ||
        new Set(q.tables.map(t => t.table)).size !== data.tables ||
        q.tables.reduce((n,t) => n + t.partitions, 0) !== data.partitions ||
        q.tables.reduce((n,t) => n + t.rows, 0) !== q.rows) return missing('Q01');
    return `<details class="block"><summary>Q01 下载完整性 · ${num(q.verified)} / ${num(data.partitions)} 个分区已核对 · 查看各表范围</summary>
      <p class="muted">共 ${num(q.rows)} 行。日期为各表文件的首末记录，区间内是否齐全仍需核对。</p>
      <div class="table-wrap"><table><thead><tr><th>表名</th><th>首条日期</th><th>末条日期</th>
      <th>已核分区 / 总数</th><th>行数</th></tr></thead><tbody>${q.tables.map(t =>
        `<tr><td>${esc(t.table)}</td><td>${esc(t.first || '未记录')}</td><td>${esc(t.last || '未记录')}</td>
         <td>${num(t.verified)} / ${num(t.partitions)}</td><td>${num(t.rows)}</td></tr>`).join('')}</tbody></table></div>
      </details>`;
  }

  function fields(b) {
    if (b?.state !== 'PARTIAL' || !b.fields || !b.rows) return missing('B07');
    return `<p>冲突涉及 ${num(b.fields.E)} 个字段值、${num(b.rows.E)} 行。尚有 ${num(b.fields.P)} 个字段值待核实。</p>
      <details><summary>按等级查看字段值和记录行</summary>
      <div class="table-wrap"><table><thead><tr><th>等级</th><th>含义</th><th>字段值</th><th>记录行</th></tr></thead>
      <tbody>${Object.entries(labels).map(([code, text]) =>
        `<tr><td>${code}</td><td>${text}</td><td>${num(b.fields[code])}</td><td>${num(b.rows[code])}</td></tr>`
      ).join('')}</tbody></table></div>
      <p class="muted">按最高优先级展示。C 仅指交易日期不适用。整行缺失和未接入的检查另验，零条记录不能证明没有缺口。</p></details>`;
  }

  function license(a) {
    if (a?.state !== 'PARTIAL') return missing('A07');
    return `<dl class="kv"><dt>合同</dt><dd>${a.contract === false ? '未核实' : '待复核'}</dd>
      <dt>留存范围</dt><dd>${a.retention === false ? '未确认' : '待复核'}</dd>
      <dt>云端使用</dt><dd>${a.cloud === false ? '未获放行' : '待复核'}</dd></dl>
      <p class="muted">还需核对付费期间、适用表和留存条款。证据时间 ${time(a.at)}</p>`;
  }

  function usage(q, esc) {
    if (q?.state !== 'PARTIAL' || !Array.isArray(q.purposes) || q.purposes.length !== uses.size ||
        ![...uses.keys()].every(k => q.purposes.some(p => p.purpose === k))) return missing('Q21');
    return `<p class="muted">回执时间 ${time(q.at)}。按历史候选记录列出资格未知数，不能据此剔除候选或推断当期覆盖率。</p>
      <div class="table-wrap"><table><thead><tr><th>用途</th><th>资格未知 / 候选记录</th><th>当时资格</th><th>待核事项</th></tr></thead>
      <tbody>${q.purposes.map(p => `<tr><td>${uses.get(p.purpose)}</td>
        <td>${p.keys == null ? '分母未提供' : num(p.unknown) + ' / ' + num(p.keys)}</td>
        <td>${p.eligible === false ? '未放行' : '待核实'}</td>
        <td>${p.gaps?.length ? p.gaps.map(esc).join('<br>') : '缺口未知'}</td></tr>`).join('')}</tbody></table></div>`;
  }

  function panel(data, esc) {
    if (!['ok','partial'].includes(data?.status) || !data.snapshot || !data.rules || !data.receipts ||
        !Array.isArray(data.missing) || !/^[a-f0-9]{64}$/.test(data.plan_sha256)) throw Error();
    const read = code => {
      const receipt = data.receipts[code];
      return !data.missing.includes(code) && /^[a-f0-9]{64}$/.test(receipt?.sha256) ? receipt : null;
    };
    return `<div class="panel"><div class="panel-h"><h2>数据质量与许可</h2>
      <span class="badge warn">冻结快照 · 仅供核查</span></div>
      <p>${esc(data.snapshot)} · ${esc(data.rules)} · ${num(data.tables)} 张表 · ${num(data.fields)} 个字段 · ${num(data.partitions)} 个分区</p>
      <p class="muted">候选目录创建于 ${time(data.created)} · 本次读取 ${time(data.checked_at)}</p>
      <div class="grid2"><div><h3>B07 字段质量</h3>${fields(read('B07'))}</div>
      <div><h3>A07 许可范围</h3>${license(read('A07'))}</div></div>
      ${coverage(read('Q01'), data, esc)}
      <div class="block"><h3>Q21 历史用途缺口</h3>${usage(read('Q21'), esc)}</div>
      <details class="block"><summary>核对版本摘要 · SHA-256</summary>
        <p>清单 <code>${esc(data.plan_sha256)}</code></p>${codes.map(code =>
          `<p>${code} <code>${esc(read(code)?.sha256 || '未核实')}</code></p>`).join('')}</details>
      <button class="btn small" type="button" data-refresh>重新读取回执</button></div>`;
  }

  // These checks use only the synthetic text in their own panel.
  function requireValue(ok, message) {
    if (!ok) throw new Error(message);
  }

  function dateOK(value) {
    return /^\d{4}-\d\d-\d\d$/.test(value) && Number.isFinite(Date.parse(value)) &&
      new Date(value).toISOString().slice(0,10) === value;
  }

  function instant(value) {
    const ok = dateOK(value.slice(0,10)) &&
      /^T(?:[01]\d|2[0-3]):[0-5]\d(?::[0-5]\d)?(?:Z|[+-](?:0\d|1[0-3]):[0-5]\d|[+-]14:00)$/.test(value.slice(10)) &&
      !value.endsWith('-00:00');
    requireValue(ok && Number.isFinite(Date.parse(value)), '时间无效或缺少明确时区，请使用带 Z 或偏移量的 ISO 时间。');
    return Date.parse(value);
  }

  function lines(text) {
    const rows = text.split('\n');
    requireValue(text && rows.length <= 100, '请输入 1 至 100 行样例。');
    return rows.map(line => line.split(/[,，]/).map(s => s.trim()));
  }

  function versions(v) {
    const cutoff = instant(v.cutoff);
    const seen = new Map();
    let previous = -Infinity, historical, replay;
    const result = lines(v.chain).map((columns, i) => {
      const [id, content, published, available, received] = columns;
      requireValue(columns.length === 5 && id && content, '第 ' + (i+1) + ' 行缺少版本、内容或时间列。');
      requireValue(!seen.has(id), seen.get(id) === content ? '版本重复，请核对修订链。' : '来源漂移，同一版本的内容发生变化。');
      seen.set(id, content);
      requireValue(available && v.proof === '已提供样例依据', '可用时间缺证，不能支持严格历史重建。');
      const start = instant(available), arrival = instant(received);
      requireValue(instant(published) <= start && start <= arrival && start > previous,
        '请核对发布、可用、入库顺序，并按可用时间递增填写修订。');
      previous = start;
      if (start <= cutoff) historical = id;
      if (arrival <= cutoff) replay = id;
      return id + ' · ' + content + ' · 可用 ' + available + ' · 入库 ' + received;
    });
    return ['历史可得版本 · ' + (historical || '不可见'), '原样回放版本 · ' + (replay || '不可见'), ...result];
  }

  function identity(v) {
    requireValue(v.market === 'XNAS' && v.calendar === v.market && v.calendarVersion,
      '目标市场日历或版本缺失，不能借用其他市场日历。');
    const parts = new Intl.DateTimeFormat('en-CA', {timeZone:'America/New_York', year:'numeric',
      month:'2-digit', day:'2-digit', hour:'2-digit', minute:'2-digit', hourCycle:'h23'})
      .formatToParts(instant(v.at));
    const local = Object.fromEntries(parts.map(x => [x.type,x.value]));
    const day = [local.year,local.month,local.day].join('-');
    const clock = day + ' ' + local.hour + ':' + local.minute + ' America/New_York · ' + v.calendarVersion;
    requireValue(day === v.day, '时点对应纽约日期 ' + day + '，缺少该日的样例日历。');
    if (v.session === '休市') return [clock, '样例日历为休市日，不推算下一交易日。'];
    requireValue(v.session === '交易日' && v.vendor && v.symbol && v.share, '缺交易日状态、来源、代码或类别。');
    const matches = [];
    for (const row of lines(v.mapping)) {
      const [vendor,symbol,share,start,end,id] = row;
      requireValue(row.length === 6 && vendor && symbol && share && id && dateOK(start) && dateOK(end) && start <= end,
        '映射须有六列，并提供有效起止日期和证券编号。');
      if (vendor === v.vendor && symbol === v.symbol && share === v.share && start <= day && day <= end)
        matches.push(id);
    }
    requireValue(matches.length === 1, matches.length ? '有效区间重叠，身份不唯一。' : '没有对应身份，不能跨供应商合并。');
    return [clock, '样例映射 · ' + v.vendor + ' / ' + matches[0] + ' / ' + v.share];
  }

  function units(v) {
    requireValue(/^-?\d{1,24}(?:\.\d{1,12})?$/.test(v.amount), '请输入普通十进制金额。');
    requireValue(['CNY','USD'].includes(v.currency) && ['年度','单季','累计'].includes(v.period) &&
      ['合并','母公司'].includes(v.basis) &&
      dateOK(v.end), '币种、期间、截止日或会计维度不明，不能合并。');
    const places = new Map([['元',0],['万元',4],['百万元',6]]);
    requireValue(places.has(v.from) && places.has(v.to), '缺少单位。');
    const shift = places.get(v.from) - places.get(v.to);
    const [whole,fraction=''] = v.amount.replace(/^-/,'').split('.');
    // Shift decimal digits directly so small amounts survive a round trip.
    const digits = '0000000' + whole + fraction + '000000';
    const point = 7 + whole.length + shift;
    const number = digits.slice(0,point).replace(/^0+(?=\d)/,'') + '.' + digits.slice(point);
    const converted = (v.amount.startsWith('-') ? '-' : '') + number.replace(/\.?0+$/,'');
    return [v.currency + ' · ' + v.period + ' · ' + v.end + ' · ' + v.basis,
      v.amount + ' ' + v.from + ' → ' + converted + ' ' + v.to,
      '还原原单位时乘以 10 的 ' + (-shift) + ' 次方。仅换算单位，不换汇或合并期间。'];
  }

  function prices(v) {
    const expected = v.expected.split(/[,，]/).map(x => x.trim());
    requireValue(dateOK(v.priceDay) && expected.every(Boolean) && new Set(expected).size === expected.length,
      '请提供有效日期和无重复的应有编号。');
    const seen = new Map(), bad = new Set(), issues = [];
    let duplicates = 0, missingPrices = 0;
    lines(v.quotes).forEach((row,i) => {
      const [id,price] = row, n = i+1;
      if (!id || row.length > 2 || !expected.includes(id)) {
        issues.push('第 ' + n + ' 行缺少主键、列数有误或超出范围。');
        return;
      }
      if (seen.has(id)) {
        duplicates++;
        bad.add(id);
        issues.push(id + ' 重复主键 · 第 ' + seen.get(id) + '、' + n + ' 行');
      } else seen.set(id,n);
      if (!price || !/^\d+(?:\.\d+)?$/.test(price) || !Number.isFinite(+price) || +price <= 0) {
        if (!price) missingPrices++;
        bad.add(id);
        issues.push(id + ' 第 ' + n + ' 行' + (price ? '价格无效' : '缺失价格'));
      }
    });
    const absent = expected.filter(id => !seen.has(id));
    if (absent.length) issues.push('缺少整行 · ' + absent.join('、'));
    const valid = seen.size - bad.size;
    const scope = !valid ? '整批不可用' : issues.length ? '局部异常，隔离问题记录' : '样例未发现键或价格异常';
    return [v.priceDay + ' · ' + scope + ' · 无上述异常 ' + valid + ' / ' + expected.length,
      '重复记录 ' + duplicates + ' · 缺失价格 ' + missingPrices + ' · 缺行 ' + absent.length,
      v.priceType === '未知' || v.action === '未知' ? '调整方式或行动不明，限制整批收益与成交用途。' :
        v.priceType === '原始价' ? '原始价不能证明成交，收益须另核公司行动。' : '调整后价格不能直接当作实际成交价格。',
      '公司行动 · ' + v.action + '，需独立核对生效日和权益处理。', ...issues];
  }

  const exercises = [
    ['D09-04 / D09-10 · 修订与历史时点', versions, [
      ['cutoff','查询截止时间','2025-06-02T21:06Z'],
      ['proof','可用时间依据',['已提供样例依据','缺证']],
      ['chain','逐行输入版本、内容标记、发布时间、可用时间、入库时间',
        'v1,初报,2025-06-02T21:00Z,2025-06-02T21:05Z,2025-06-02T21:12Z\nv2,修订,2025-06-02T21:10Z,2025-06-02T21:10Z,2025-06-02T21:15Z',true]
    ]],
    ['D09-05 / D09-06 · 证券身份与市场日历', identity, [
      ['at','查询时点','2025-06-02T13:30Z'], ['market','目标市场','XNAS'], ['calendar','日历市场','XNAS'],
      ['calendarVersion','日历版本','示例01'], ['day','日历日期（纽约）','2025-06-02'],
      ['session','人工日历',['交易日','休市','未知']], ['vendor','供应商','甲'], ['symbol','代码','TEST'],
      ['share','类别（期权含到期日）','普通股'],
      ['mapping','供应商、代码、类别、起日、止日（含）、来源证券编号',
        '甲,TEST,普通股,2024-01-01,2024-12-31,A1\n甲,TEST,普通股,2025-01-01,2025-12-31,A2',true]
    ]],
    ['D09-08 · 单位与财报口径', units, [
      ['amount','金额','1'], ['from','原单位',['百万元','万元','元']], ['to','目标单位',['万元','元','百万元']],
      ['currency','币种',['CNY','USD','未知']], ['period','期间',['年度','单季','累计','未知']],
      ['end','期间截止日','2025-12-31'], ['basis','会计维度',['合并','母公司','未知']]
    ]],
    ['D09-09 / D09-11 · 价格与质量缺口', prices, [
      ['priceDay','同一观察日','2025-06-02'], ['priceType','价格口径',['拆股调整价','总回报价','原始价','未知']],
      ['action','公司行动',['拆并股','分红','退出','无','未知']], ['expected','应有证券编号','S1,S2,S3,S4'],
      ['quotes','每行输入证券编号、价格，空价保留逗号','S1,20\nS2,15\nS2,16\nS3,',true]
    ]]
  ];

  function laboratory(host, esc) {
    host.innerHTML = `<div class="panel"><div class="panel-h"><h2>手工样例核对</h2>
      <span class="badge warn">隔离 · 仅本页内存</span></div>
      <p class="muted">仅填写合成样例。逗号分列，日期用 YYYY-MM-DD。结果不修改上方回执，不授予业务资格。</p>
      ${exercises.map(([title,,inputs],i) => `<details class="block" data-check="${i}">
        <summary>${title}</summary><div class="row">${inputs.map(([key,label,value,multi]) =>
          `<label class="field${multi ? ' full' : ''}">${label}${Array.isArray(value)
            ? `<select autocomplete="off" data-key="${key}">${value.map(s => `<option>${s}</option>`).join('')}</select>`
            : multi ? `<textarea data-key="${key}" autocomplete="off" spellcheck="false" rows="4" cols="58" maxlength="6000">${value}</textarea>`
              : `<input data-key="${key}" autocomplete="off" spellcheck="false" maxlength="256" value="${value}">`}</label>`
        ).join('')}</div><div class="row block">
        <button type="button" class="btn primary" data-run>核对样例</button>
        <button type="button" class="btn small" data-reset>恢复示例</button></div>
        <div role="status" data-result></div></details>`).join('')}</div>`;
    exercises.forEach(([,check,inputs],i) => {
      const box = host.querySelector(`[data-check="${i}"]`);
      const result = box.querySelector('[data-result]');
      const field = key => box.querySelector(`[data-key="${key}"]`);
      box.oninput = box.onchange = () => { result.textContent = '输入已变更，请重新核对。'; };
      box.querySelector('[data-run]').onclick = () => {
        const values = Object.fromEntries(inputs.map(([key]) => [key,field(key).value.trim()]));
        try {
          result.innerHTML = check(values).map(line => `<p>${esc(line)}</p>`).join('');
        } catch (error) {
          result.textContent = '样例受限 · ' + error.message;
        }
      };
      box.querySelector('[data-reset]').onclick = () => {
        for (const [key,,value] of inputs) field(key).value = Array.isArray(value) ? value[0] : value;
        result.textContent = '';
      };
    });
  }


  async function refresh(host, esc) {
    host.innerHTML = '<p role="status">正在核对质量与许可回执…</p>';
    try {
      const response = await fetch('/api/portal/quality', {
        cache:'no-store', mode:'same-origin', redirect:'error', signal:globalThis.AbortSignal?.timeout?.(18000)
      });
      if (!response.ok) throw Error();
      host.innerHTML = panel(await response.json(), esc);
    } catch {
      host.innerHTML = '<div class="panel"><p role="alert">无法核对质量与许可。请检查本机接口、T7 挂载和版本清单。</p>' +
        '<button class="btn small" type="button" data-refresh>重试</button></div>';
    }
    host.querySelector('[data-refresh]').onclick = () => refresh(host, esc);
  }

  sections.quality = (root, ctx) => {
    root.innerHTML = '<div data-quality-view></div><div data-quality-lab></div>';
    laboratory(root.querySelector('[data-quality-lab]'), ctx.esc);
    return refresh(root.querySelector('[data-quality-view]'), ctx.esc);
  };
})();
