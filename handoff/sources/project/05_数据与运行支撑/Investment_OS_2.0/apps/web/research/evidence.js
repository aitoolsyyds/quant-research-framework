;(() => {
  'use strict';
  const checks = window.PortalChecks ??= {};
  const requireThat = (ok, message) => { if (!ok) throw new Error(message); };
  const fmt = x => Number(x.toFixed(6)).toString();
  const list = a => a.length ? a.join('、') : '无';
  const date = s => /^\d{4}-\d\d-\d\d$/.test(s) && Number.isFinite(Date.parse(s)) &&
    new Date(s).toISOString().slice(0,10) === s;
  function clock(s) {
    requireThat(date(s.slice(0,10)) && /^T([01]\d|2[0-3]):[0-5]\d(:[0-5]\d)?(Z|[+-](?:0\d|1[0-3]):[0-5]\d|[+-]14:00)$/.test(s.slice(10))
      && !s.endsWith('-00:00'), '请填写有效日期和带 Z 或明确偏移量的时刻。');
    return Date.parse(s);
  }
  function number(s) {
    requireThat(/^-?\d{1,12}(\.\d{1,8})?$/.test(s), '数字缺失或无效，请填普通十进制数。');
    return Number(s);
  }
  function positive(s) {
    requireThat(/^[1-9]\d{0,4}$/.test(s), '窗口和期限须为正整数。');
    return Number(s);
  }
  function rows(text, count, unique = true) {
    const lines = text.split('\n'), seen = new Set();
    requireThat(text && lines.length <= 40, '请填 1 至 40 行合成样例。');
    return lines.map((line,i) => {
      const values = line.split(/[,，]/).map(t => t.trim());
      requireThat(values[0] && values.length === count, '第 ' + (i+1) + ' 行缺编号或列数不符，应为 ' + count + ' 列。');
      requireThat(!unique || !seen.has(values[0]), '重复编号 · ' + values[0]);
      seen.add(values[0]);
      return values;
    });
  }
  function identifiers(text) {
    const ids = text.split(/[,，]/).map(t => t.trim());
    requireThat(ids.every(Boolean) && new Set(ids).size === ids.length, '应有编号为空或重复。');
    return ids;
  }

  function definition(v) {
    const window = positive(v.window);
    const signature = [v.formula,v.window,v.direction].join('/');
    requireThat(v.version !== '示例01' || signature === '比值/3/正向',
      '定义冲突 · 示例01 固定为比值、3 期、正向。改变口径请另填版本。');
    const output = [v.ref + ' · ' + v.version + ' · ' + signature + ' · ' + v.source,
      '假设 · ' + v.hypothesis + '。检验下一期同池排序，独立样本方向相反时复核假设。'];
    for (const [id,n,a,b,state] of rows(v.inputs,5)) {
      requireThat(['正常','合法空','不可用'].includes(state), '输入状态应为正常、合法空或不可用。');
      let note;
      if (state !== '正常') note = state === '合法空' ? '合法无值' : '数据不可用';
      else if (!/^\d{1,5}$/.test(n)) note = '观察期数未知';
      else if (+n < window) note = '窗口不足';
      else if (!a || !b) note = '缺少组件';
      else if (v.formula === '比值' && number(b) === 0) note = '分母为零';
      else {
        const raw = v.formula === '比值' ? number(a)/number(b) : number(a)-number(b);
        note = (raw === 0 ? '有效零值' : '有效') + ' · 原值 ' + raw + ' · 方向处理 ' + (v.direction === '正向' ? raw : -raw);
      }
      output.push(id + ' · ' + note);
    }
    return output;
  }

  function universe(v) {
    const cutoff = clock(v.cutoff);
    requireThat(date(v.day), '股票池日期无效。');
    const local = new Intl.DateTimeFormat('en-US',{timeZone:'America/New_York',
      year:'numeric',month:'2-digit',day:'2-digit'}).formatToParts(cutoff);
    const parts = Object.fromEntries(local.map(p => [p.type,p.value]));
    requireThat(v.day === [parts.year,parts.month,parts.day].join('-'), '资料截止与股票池须为同一纽约日期，防止晚到修订回填。');
    const pool = [], outside = [], unknown = [], gaps = [], visible = [];
    for (const [id,start,end,member,original,revision] of rows(v.members,6)) {
      requireThat(date(start) && (end === '-' || end === '?' || (date(end) && end > start)), id + ' 上市或退市日期有误。');
      requireThat(['是','否','?'].includes(member), '历史成员请填是、否或 ?。');
      if (start > v.day || (date(end) && end <= v.day)) outside.push(id);
      else if (member === '?' || end === '?' || v.history !== '有历史依据') unknown.push(id);
      else if (member === '否') outside.push(id);
      else {
        pool.push(id);
        if (!original || original === '?') { gaps.push(id); continue; }
        const first = clock(original), revised = revision && revision !== '?' ? clock(revision) : null;
        requireThat(revised === null || revised > first, id + ' 修订必须晚于原版。');
        if (first > cutoff) gaps.push(id);
        else visible.push(id + (revised !== null && revised <= cutoff ? ' 修订版' : ' 初版'));
      }
    }
    return ['合格池 · ' + list(pool) + ' ｜ 排除 · ' + list(outside),
      '资格未知 · ' + list(unknown) + ' ｜ 资料缺口 · ' + list(gaps),
      '可见资料 ' + visible.length + ' / ' + pool.length + ' · ' + list(visible),
      unknown.length || gaps.length || !pool.length ? '范围受限，禁止用当前名单或晚到修订回填。' : '仅核对所填候选。'];
  }

  function label(v) {
    const score = number(v.score), signal = clock(v.signal);
    const report = ['保留样例评分 · ' + score + ' · ' + v.signal];
    try {
      return evaluateLabel(v,signal,report);
    } catch (error) {
      return [...report,'标签缺口 · ' + error.message];
    }
  }

  function evaluateLabel(v,signal,report) {
    const gap = reason => [...report,'标签缺口 · ' + reason];
    if (!v.entry || !v.exit || !v.known) return gap('入口、期末或标签可知时间缺失');
    const start = clock(v.entry), end = clock(v.exit);
    if (start <= signal) return gap('入口必须晚于信号，不能倒用此前收盘');
    if (end <= start || clock(v.known) < end) return gap('期末或可知时间顺序错误');
    if (!v.price) return gap('首个允许时点无报价，不顺延');
    if (!v.value) return gap(v.event === '退市' ? '退市残值未知' : '样本末尾无未来价格');
    if (v.event === '口径未知') return gap('公司行动口径待核');
    const price = number(v.price), value = number(v.value), shares = number(v.shares), cash = number(v.cash);
    if (price <= 0 || shares <= 0 || cash < 0 || value < 0 || (!value && v.event !== '退市'))
      return gap('入口价格、期末值、现金或股数不合法');
    return [...report, v.entry + ' 至 ' + v.exit + ' · 可知 ' + v.known,
      '毛收益标签 ' + fmt(100*((value*shares+cash)/price-1)) + '% · 仅作手算对照'];
  }

  const mean = a => a.reduce((sum,x) => sum+x,0)/a.length;
  // Average ranks for ties. Both methods share exactly the same labelled observations.
  const ranks = a => a.map(x => a.filter(y => y<x).length + (a.filter(y => y===x).length+1)/2);
  function correlation(x,y) {
    const mx = mean(x), my = mean(y);
    const a = x.map(z => z-mx), b = y.map(z => z-my);
    const dot = (u,w) => u.reduce((s,z,i) => s+z*w[i],0);
    return fmt(dot(a,b)/Math.sqrt(dot(a,a)*dot(b,b)));
  }
  function compare(v) {
    requireThat(date(v.period), '截面日期无效。');
    const input = rows(v.pairs,4), valid = input.filter(row => row.every(Boolean));
    const result = [v.period + ' · 同池有效 ' + valid.length + ' / ' + input.length +
      ' · 缺口 ' + list(input.filter(row => !row.every(Boolean)).map(row => row[0]))];
    const returns = valid.map(row => number(row[3]));
    for (const col of [1,2]) {
      const name = col === 1 ? '甲' : '乙', scores = valid.map(row => number(row[col]));
      if (valid.length < 3 || new Set(scores).size < 2 || new Set(returns).size < 2) {
        result.push(name + ' · 相关性不可计算，样本不足或分数、收益恒定。');
        continue;
      }
      result.push(name + ' · Rank IC ' + correlation(ranks(scores),ranks(returns)) + ' · 线性 IC ' + correlation(scores,returns));
      const order = valid.map((_,i) => i).sort((i,j) => scores[i]-scores[j]);
      const n = Math.floor(order.length/2);
      if (scores[order[n-1]] === scores[order[n]] || scores[order.at(-n)] === scores[order.at(-n-1)]) {
        result.push('分组边界同分，暂不拆组。');
        continue;
      }
      const low = order.slice(0,n), high = order.slice(-n);
      const group = ids => list(ids.map(i => valid[i][0]));
      const spread = mean(high.map(i => returns[i])) - mean(low.map(i => returns[i]));
      result.push('高组 ' + group(high) + ' · 低组 ' + group(low) + ' · 毛差 ' + fmt(spread) + ' 个百分点');
    }
    return [...result,'单期排序只描述预测关系。未核换手、成本和净策略价值。'];
  }

  function split(v) {
    const boundary = clock(v.boundary);
    let kept = 0;
    const detail = rows(v.train,4).map(([id,start,end,known]) => {
      const t = clock(start), e = clock(end), k = clock(known);
      requireThat(t < e && e <= k, id + ' 样本或标签时间顺序错误。');
      const reason = e === boundary ? '边界相等' : e > boundary ? '跨界或在测试期内' :
        k >= boundary ? '标签迟到' : '可保留';
      if (e < boundary && k < boundary) kept++;
      return id + ' · ' + reason;
    });
    const attempts = rows(v.trials,2);
    const values = attempts.map(row => number(row[1]));
    return ['训练记录可保留 ' + kept + ' / ' + detail.length, ...detail,
      '尝试 ' + attempts.length + ' 组 · 手填结果范围 ' + Math.min(...values) + ' 至 ' + Math.max(...values),
      v.peek === '冻结后未调参' && kept ? '按所填记录未见测试调参，独立性仍需凭证。' : '仅探索性 · 重新冻结并使用未查看的独立区间。'];
  }

  function handoff(v) {
    const cutoff = clock(v.asof), expected = identifiers(v.pool);
    const batches = rows(v.methods,7);
    requireThat(batches.length === 2 && batches[0][1] !== batches[1][1], '请提供两个不同类型的批次。');
    const scores = rows(v.scores,5,false);
    requireThat(scores.every(row => batches.some(b => b[0] === row[0])), '存在未登记批次。');
    const output = [];
    let compatible = true;
    for (const [batch,type,version,window,reader,increment,net] of batches) {
      requireThat(type && version && reader && positive(window), '类型、版本、窗口和入口不能为空。');
      const seen = new Set(), visible = [], missing = [], late = [];
      for (const [key,id,value,at,ret] of scores) {
        if (key !== batch) continue;
        requireThat(expected.includes(id) && !seen.has(id), '重复或池外证券 · ' + id);
        seen.add(id);
        if (!value || !at || clock(at)>cutoff) { late.push(id); continue; }
        visible.push(id + '=' + number(value));
        if (!ret) missing.push(id);
        else number(ret);
      }
      const absent = expected.filter(id => !seen.has(id));
      compatible = compatible && reader === '样例入口' && visible.length === expected.length;
      output.push(batch + ' · ' + type + ' / ' + version + ' / 窗口 ' + window + ' · 可读评分 ' +
        visible.length + '/' + expected.length + ' · ' + list(visible),
        '漏产 ' + list(absent) + ' · 迟到或缺评分 ' + list(late) + ' · 标签缺口 ' + list(missing),
        '手填样本外增量 ' + (increment || '未知') + ' · 扣费价值 ' + (net || '未知'));
    }
    return [...output, compatible ? '两个批次符合相同样例读取格式。' : '复用缺口 · 核对评分范围和入口，改写流程不能算复用。',
      '逐股复算 · ' + v.recheck + ' ｜ 接收回执 · ' + v.receipt + ' ｜ 正式采用 · 未核验'];
  }

  function adoption(v) {
    const scope = v.scope === 'Nasdaq 普通股' && v.independent === '有独立样例复核' && v.report;
    const decision = !scope || v.outcome === '仅有计算结果' ? '证据不足，保留原规则' :
      v.outcome === '无增量' || v.cost === '扣费后无价值' ? '不支持修改规则' :
      v.cost === '扣费后仍有价值' ? '支持提交人工复审' : '证据不足，补核成本';
    return [v.rule + ' · ' + decision, '样例报告 ' + (v.report || '缺失') + ' · ' + v.scope + ' · ' + v.outcome +
      ' · ' + v.cost, '仅作证据判断练习，不修改政策。'];
  }

  function register(v) {
    const expected = identifiers(v.keys), newest = new Map(), seen = new Set();
    let ignored = 0;
    for (const [id,at,state,value,ref] of rows(v.log,5,false)) {
      requireThat(expected.includes(id) && ref && ['评分','合法空','失败'].includes(state), '超出范围、状态不明或缺少证据号。');
      if (state === '评分') number(value);
      else requireThat(state === '失败' || value === '', '合法空值不可附带评分。');
      const t = clock(at), old = newest.get(id);
      requireThat(t <= clock(v.until), '证据晚于登记截止时间。');
      const identity = JSON.stringify([id,t]);
      requireThat(!seen.has(identity), '同键同一时点登记冲突。');
      seen.add(identity);
      if (old) ignored++;
      if (!old || old.t < t) newest.set(id,{state,value,ref,t,at});
    }
    const result = [], absent = [];
    let valid = 0, empty = 0, failed = 0;
    for (const key of expected) {
      const row = newest.get(key);
      if (!row) { absent.push(key); continue; }
      if (row.state === '评分') valid++;
      else if (row.state === '合法空') empty++;
      else failed++;
      result.push([key,row.state,row.value,row.ref,row.at].filter(Boolean).join(' · '));
    }
    return [v.run + ' · 评分 ' + valid + ' / ' + expected.length + ' · 合法空 ' + empty + ' · 失败 ' + failed,
      '漏产 ' + list(absent) + ' · 忽略旧登记 ' + ignored, ...result,
      failed || absent.length ? '部分批次，保留失败与漏产。' : '仅所填范围有记录，不代表历史全量通过。'];
  }

  const cutoff = '2025-01-06T21:06Z';
  const members = 'A,2020-01-01,2025-02-01,是,2025-01-06T20:00Z,2025-01-06T21:10Z\nB,2025-01-07,-,是,?,\nC,2022-01-01,-,是,2025-01-06T21:05Z,';
  const pairs = 'A,1,4,-2\nB,2,3,0\nC,3,2,1\nD,4,1,3';
  const methods = '甲,价格,示例01,10,样例入口,正,待核\n乙,财报,示例02,4,样例入口,负,无';
  const log = 'A,2025-01-06T21:05Z,评分,0,R2\nB,2025-01-06T21:04Z,合法空,,R3';
  const specs = [
    ['F03-01 / F03-03','定义与手算',definition,
      '从上方目录抄录编号及组件作为对照。这里仅验算虚构的 A/B 或 A−B，窗口仅检查最低期数，不复现目录公式。',
      {ref:['目录对照','TALIB::ROC / TALIB::ROC'],source:['假设出处','手算示例卡'],version:['草案版本','示例01'],
       hypothesis:['经济假设','相对强度可能延续'],formula:['手算式',['比值','差值']],window:['最低期数','3'],
       direction:['方向',['正向','反向']],inputs:['编号、期数、A、B、状态','甲,3,6,2,正常\n乙,4,0,2,正常',true]},
      [['同版改窗口',{window:'5'}],['五种缺口',{inputs:'甲,3,0,1,正常\n乙,3,,,合法空\n丙,2,1,1,正常\n丁,3,2,0,正常\n戊,3,,1,正常\n己,3,,,不可用'}]]],
    ['F03-02','历史股票池',universe,
      '以永久编号核对上市日到退市日前的范围。未退市填 -，未知填 ?，没有修订留空。只输入同一市场交易日的时点。',
      {day:['交易日','2025-01-06'],cutoff:['资料截止',cutoff],history:['成员来源',['有历史依据','仅当前名单']],
       members:['编号、上市日、退市日、成员、初版可用、修订可用',members,true]},
      [['当前名单',{history:'仅当前名单'}],['未知退市和迟到',{members:members+'\nD,2020-01-01,?,是,?,\nE,2020-01-01,-,是,2025-01-07T00:00Z,'}]]],
    ['F03-04','信号和事后标签',label,
      '人工指定首个允许入口和期末，使用未调整价。按原始一股输入期末股数及累计现金，残值按期末每股填。',
      {score:['样例评分','0'],signal:['信号可用',cutoff],entry:['允许入口','2025-01-07T14:30Z'],price:['入口报价','10'],
       exit:['期末时点','2025-01-08T21:00Z'],known:['标签可知','2025-01-08T21:05Z'],
       event:['行动口径',['正常或已处理','退市','口径未知']],value:['期末价或残值','11'],shares:['期末股数','1'],cash:['现金','0']},
      [['倒用收盘',{entry:'2025-01-06T21:00Z'}],['无报价',{price:''}],['退市待核',{event:'退市',value:''}]]],
    ['F03-05','同池方法对比',compare,
      '同一天的两组手填评分与未来收益。仅取三列齐全的交集，至少三条才做样例相关。并列取平均秩，奇数分组略去中位。',
      {period:['比较日期','2025-01-06'],pairs:['证券、甲分、乙分、事后收益（%）',pairs,true]},
      [['甲分恒定',{pairs:'A,1,4,-2\nB,1,3,0\nC,1,2,1\nD,1,1,3'}],['标签不足',{pairs:'A,1,4,-2\nB,2,3,0\nC,3,2,'}]]],
    ['F03-06','样本外边界',split,
      '训练标签的结束和可知时间均须早于测试起点。填写每次尝试的同口径指标，范围仅描述敏感性。',
      {boundary:['测试起点','2025-02-01T00:00Z'],peek:['测试集使用',['冻结后未调参','看过测试后调参']],
       train:['编号、起点、标签结束、可知时间','甲,2025-01-01T00:00Z,2025-01-05T00:00Z,2025-01-06T00:00Z',true],
       trials:['尝试编号、指标值','短窗,0.1\n长窗,-0.01',true]},
      [['四条边界',{train:['01-15','02-01','02-02','01-31'].map((d,i)=>'ABCD'[i]+',2025-01-01T00:00Z,2025-'+d+'T00:00Z,2025-'+(i===3?'02-03':d)+'T01:00Z').join('\n')}],['测试污染',{peek:'看过测试后调参'}]]],
    ['F03-07 / F03-08','评分交接与跨类型复用',handoff,
      '用同一组资格编号读取两份合成批次。入口须填“样例入口”。标签可以缺失，独立效果按报告手填。',
      {pool:['资格快照编号列表','A,B'],asof:['读取截止',cutoff],recheck:['逐股复算',['待核','已填复核','不一致']],
       receipt:['接收回执',['无','仅样例接收','拒收']],methods:['批次、类型、版本、窗口、入口、样本外增量、扣费价值',methods,true],
       scores:['批次、证券、评分、可用时间、事后标签（%）','甲,A,0,'+cutoff+',\n甲,B,2,'+cutoff+',1\n乙,A,3,'+cutoff+',0\n乙,B,1,'+cutoff+',2',true]},
      [['需改写入口',{methods:methods.replace('示例02,4,样例入口','示例02,4,重写')}],['迟到和漏产',{scores:'甲,A,2,2025-02-01T00:00Z,\n乙,B,1,'+cutoff+',2'}]]],
    ['S01-13','采用证据判断',adoption,
      '核对适用范围与独立证据。各结论为手工声明，不向投资规则写入。',
      {rule:['待评规则','增加候选排序条件'],report:['报告编号','合成报告01'],scope:['研究范围',['Nasdaq 普通股','其他市场','范围不明']],
       independent:['独立性',['有独立样例复核','缺独立复核']],outcome:['检验结论',['有增量','无增量','仅有计算结果']],
       cost:['成本结论',['扣费后仍有价值','扣费后无价值','未验']]},
      [['仅有计算',{outcome:'仅有计算结果'}],['市场不符',{scope:'其他市场'}],['无增量',{outcome:'无增量'}]]],
    ['D00-11','批次登记缺口',register,
      '同一模拟运行按来源时间取最新证据。主键须含所需期间及组件，合法空不填分数，失败可填原因。',
      {run:['运行标识','合成批次01'],keys:['应有主键','A,B'],until:['登记截止',cutoff],
       log:['主键、来源时点、状态、评分或原因、证据号',log,true]},
      [['旧证据与漏产',{keys:'A,B,C,D',log:log+'\nA,2025-01-06T21:00Z,失败,旧记录,R1\nC,2025-01-06T21:05Z,失败,缺源,R4'}],
       ['登记冲突',{log:log+'\nA,2025-01-06T21:05Z,评分,3,R9'}]]]
  ];

  checks.factors = (root,{esc}) => {
    root.innerHTML = '<section class="panel"><div class="panel-h"><h2>因子证据核对</h2>' +
      '<span class="badge warn">合成示例 · 仅本页内存</span></div>' +
      '<p class="muted">各项独立。只填虚构资料，逗号分列，每行一条。示例按钮替换本项输入。无正式计算、登记或采用。</p>' +
      specs.map(([code,title,,hint,fields,variants],i) => {
        const controls = Object.entries(fields).map(([key,[label,value,multi]]) => {
          const attrs = `data-field="${key}" autocomplete="off" spellcheck="false" aria-label="${title} · ${label}"`;
          const control = Array.isArray(value) ? `<select ${attrs}>${value.map(s=>`<option>${s}</option>`).join('')}</select>` :
            multi ? `<textarea ${attrs} rows="4" maxlength="6000"></textarea>` : `<input ${attrs} maxlength="160">`;
          return `<label class="field${multi?' full':''}">${label}${control}</label>`;
        });
        const buttons = ['合成示例',...variants.map(v=>v[0]),'清空'].map((label,j) =>
          `<button type="button" data-mode="${j}" class="btn small" aria-label="${title} · ${label}">${label}</button>`);
        return `<details class="dt block" data-case="${i}"><summary>${code} · ${title}</summary>
          <p class="muted">${hint}</p><div class="row">${buttons.join('')}</div>
          <div class="grid2 even">${controls.join('')}</div>
          <div class="block" role="status" data-answer></div></details>`;
      }).join('') + '</section>';
    specs.forEach(([,,evaluate,,fields,variants],i) => {
      const box = root.querySelector(`[data-case="${i}"]`);
      const result = box.querySelector('[data-answer]');
      const controls = Object.entries(fields).map(([key,[label,value]]) =>
        [key,label,value,box.querySelector(`[data-field="${key}"]`)]);
      function update() {
        try {
          const values = {};
          for (const [key,label,initial,input] of controls) {
            const value = input.value.trim();
            if (Array.isArray(initial)) requireThat(initial.includes(value), '请选择' + label);
            else if (!['entry','exit','known','price','value','report'].includes(key))
              requireThat(value, '请填写' + label);
            values[key] = value;
          }
          result.innerHTML = evaluate(values).map(line => '<p>' + esc(line) + '</p>').join('');
        } catch (error) {
          result.innerHTML = '<p class="warn">待核 · ' + esc(error.message) + '</p>';
        }
      }
      function load(alternate) {
        for (const [key,,initial,input] of controls)
          input.value = alternate ? alternate[key] ?? (Array.isArray(initial) ? initial[0] : initial) : '';
        if (alternate) update();
        else result.textContent = '已清空本项。';
      }
      for (const [,,,control] of controls) control.oninput = control.onchange = update;
      [{},...variants.map(v=>v[1]),null].forEach((data,j) => {
        box.querySelector(`[data-mode="${j}"]`).onclick = () => load(data);
      });
      load({});
    });
  };
})();
