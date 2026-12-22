;(() => {
  'use strict';
  const checks = window.PortalChecks ??= {};
  const require = (ok, message) => { if (!ok) throw new Error(message); };
  const tokens = s => s.trim().split(/\s+/);
  function rows(text, width) {
    return text ? text.split(/\n/).filter(s => s.trim()).map((line,i) => {
      const parts = tokens(line);
      require(parts.length === width, `第 ${i+1} 行应有 ${width} 列，空格分隔，缺项用 -。`);
      return parts;
    }) : [];
  }
  function integer(s, min = 0, max = 100000000) {
    require(/^-?\d+$/.test(s) && +s >= min && +s <= max, `“${s}”须为 ${min} 至 ${max} 的整数。`);
    return +s;
  }
  function decimal(s) {
    require(/^-?\d{1,8}(\.\d{1,6})?$/.test(s), `“${s}”不是有效数值（最多六位小数）。`);
    return Math.round(Number(s) * 1e6);
  }
  const score = n => String(n / 1e6);
  const rate = s => integer(s, 0, 100);
  const pct = (v, total) => (v * 100 / total).toFixed(2) + '%';
  const signed = s => integer(s, -1000000, 1000000);
  const unique = a => new Set(a).size === a.length;
  const sum = (a, fn) => a.reduce((n, r) => n + fn(r), 0);
  function clock(s) {
    const t = Date.parse(s);
    require(/^\d{4}-\d\d-\d\dT\d\d:\d\dZ$/.test(s) && Number.isFinite(t) &&
      new Date(t).toISOString().slice(0,16) + 'Z' === s, '请填写有效 UTC 时点，如 2026-03-06T21:06Z。');
    return t;
  }
  function repeat(cache, key, body) {
    require(key && key !== '-', '缺少防重编号。');
    const content = JSON.stringify(body);
    if (cache.has(key)) {
      require(cache.get(key) === content, '同编号不同内容，保留原记录，请核对版本。');
      return '重复核对，仅计一次';
    }
    cache.set(key, content);
    return '首次留痕';
  }

  function ranking(f, cache) {
    require(f.delivery !== '未到', '缺批，不能当作合法空批。');
    require(f.batch && f.batch === f.expected, '批次或版本不符。');
    const at = clock(f.at), expiry = clock(f.expiry);
    require(clock(f.visible) <= at, '评分在决策时尚不可见。');
    require(f.calendar, '缺少允许会话日历。');
    const sessions = tokens(f.calendar).map(clock).sort((a,b) => a-b);
    const next = sessions.find(t => t > at && ![0,6].includes(new Date(t).getUTCDay()));
    require(next && next < expiry, '评分已过期或没有有效的后续会话。');
    const time = '首个允许时点 ' + new Date(next).toISOString().slice(0,16) + 'Z';
    const data = rows(f.scores, 6);
    require((f.delivery === '完整空批') === !data.length, '到件声明与行数不符，空表须明确声明完整空批。');
    const fusion = f.method === 'A 减 B';
    require(f.method !== '未定' && (!fusion || f.basis === '同期限同尺度'), '方法未定、期限或尺度不兼容，停止融合。');
    const k = integer(f.k,1,1000);
    require(f.tie !== '未定', '缺并列规则。');
    const ids = data.map(r => r[0]);
    const codes = new Set(), ambiguous = new Set();
    for (const [,code] of data) {
      if (codes.has(code)) ambiguous.add(code);
      codes.add(code);
    }
    require(unique(ids) && !ids.includes('-'), '永久 ID 缺失或重复，不能凭代码猜测。');
    const accepted = [], notes = [];
    for (const [id, code, a, b, status, held] of data) {
      require(['合格','未知','不合格'].includes(status), id + ' 资格字段不明。');
      const qty = integer(held);
      if (code === '-' || ambiguous.has(code)) {
        notes.push(id + ' 映射缺失或多义，待查');
      } else if (status !== '合格') {
        notes.push(id + (status === '未知' ? ' 资格待查' : ' 不合格，排除'));
      } else if (a === '-' || (fusion && b === '-')) {
        notes.push(id + ' 缺分，待查');
      } else {
        const x = decimal(a), y = fusion ? -decimal(b) : 0;
        accepted.push({id, qty, total:x+y, detail:fusion ? `（A ${score(x)}，B 反向 ${score(y)}）` : ''});
      }
    }
    accepted.sort((a,b) => b.total-a.total ||
      (f.tie === '旧仓优先再按 ID' && Number(b.qty>0)-Number(a.qty>0)) || (a.id < b.id ? -1 : 1));
    const stamp = repeat(cache, f.batch, [f.visible, f.expiry, f.delivery,
      data.map(r => r.slice(0,5)).sort(([a],[b]) => a<b ? -1 : 1)]);
    if (!data.length) return [stamp, time, '合法完整空批，按保持规则核对旧仓，无排名。'];
    return [stamp + ' · ' + time, `合格有分 ${accepted.length}/${data.length} · 空席 ${Math.max(0,k-accepted.length)} 留现金`,
      ...accepted.map((r,i) => `${i+1}. ${r.id} · ${score(r.total)}${r.detail}${[accepted[i-1],accepted[i+1]].some(t => t?.total===r.total) ? ' · 并列' : ''}${i<k?' · 席内':''}`),
      ...notes.sort()];
  }

  function weights(f) {
    require(f.snapshot && f.snapshot === f.required && f.fresh === '有效', '旧仓快照过期或版本不符。');
    require(f.policy === '按空余席位等额', '缺配置，不能默认等权。');
    const nav = integer(f.nav,1), cash = integer(f.cash), budget = integer(f.budget,0,nav);
    const k = integer(f.seats,1,1000), buffer = integer(f.buffer);
    const single = rate(f.single), sector = rate(f.sector), floor = rate(f.floor);
    const participation = rate(f.participation), small = rate(f.small), cost = integer(f.cost,0,10000);
    const stocks = rows(f.positions,8).map(([id,place,qty,price,group,lock,volume,pending]) => {
      require(['可卖','锁定'].includes(lock), id + ' 可卖状态不明。');
      const held = integer(qty), rank = place === '-' ? null : integer(place,1);
      const p = integer(price,1), value = p * held;
      require(value <= nav, id + ' 旧仓市值超过净值。');
      require(!signed(pending), id + ' 有未结挂单，不计为实际持仓，先核对下方挂单差额。');
      return {id, rank, held, p, value, group, volume, locked:held>0 && (!rank || lock==='锁定'), blocked:lock==='锁定'};
    });
    require(stocks.length && unique(stocks.map(r => r.id)) && unique(stocks.filter(r=>r.rank).map(r=>r.rank)),
      '缺明细、重复 ID 或名次未打破并列。');
    require(sum(stocks,r=>r.value)+cash === nav, '实际持仓市值与现金不等于净值。');
    const locked = stocks.filter(r=>r.locked), fixed = sum(locked,r=>r.value);
    require(fixed<=budget && locked.length<=k, '锁仓占用超过预算或席位，不可行。');
    const seats = k-locked.length;
    const ranked = stocks.filter(r=>r.rank && !r.blocked).sort((a,b)=>a.rank-b.rank);
    const keep = ranked.filter((r,i)=>r.held && i<seats+buffer).slice(0,seats);
    const picks = new Set(keep);
    for (const r of ranked) {
      if (picks.size===seats) break;
      picks.add(r);
    }
    const slot = seats ? Math.floor((budget-fixed)/seats) : 0;
    const lines = [`锁仓占用 ${fixed} 分 · 剩余每席 ${slot} 分 · 空席 ${seats-picks.size} 留现金`];
    const issues = [], groups = new Map();
    let stock=0, traded=0, gross=0, buy=0, count=0;
    for (const r of stocks) {
      const {id, held, value, group, p} = r;
      let amount = r.locked ? value : picks.has(r) ? Math.floor(slot/p)*p : 0;
      let why = r.locked ? (r.blocked?'锁定':'缺分保留') : picks.has(r) ?
        (held ? (ranked.indexOf(r)>=seats?'缓冲续持':'续持') : '补位') : held ? '退出' : '未占席';
      const delta = Math.abs(amount-value);
      gross += delta;
      if (delta && delta*100 < small*nav) {
        amount=value;
        why='抑制小幅调整';
      }
      if (amount) {
        count++;
        if (group==='-') issues.push(id+' 缺行业');
        groups.set(group,(groups.get(group)||0)+amount);
        if (amount*100>single*nav) issues.push(id+' 单股超限');
      }
      if (amount!==value) {
        const qty = Math.abs(amount-value)/p;
        if (r.volume==='-') issues.push(id+' 缺成交量');
        else if (qty*100>integer(r.volume)*participation) issues.push(id+' 超参与率容量');
      }
      stock+=amount;
      buy+=Math.max(0, amount-value);
      traded+=Math.abs(amount-value);
      lines.push(`${id} · ${why} · ${value} → ${amount} 分（${pct(amount,nav)}）`);
    }
    for (const [group,v] of groups) if (v*100>sector*nav) issues.push(group+' 行业超限');
    if (Math.min(k,stocks.length)*single<floor) issues.push('单股上限合计低于最低股票比例，不可行');
    if (stock*100<floor*nav) issues.push('股票比例不足');
    if (count>k || stock>budget) issues.push('超出席位或预算');
    const fee = Math.ceil(traded*cost/10000);
    if (buy+fee>cash) issues.push('可用现金不足，不预支卖出款');
    if (gross!==traded && issues.length) issues.push('抑制后仍有约束冲突');
    return [...lines, `股票 ${stock} 分 + 现金 ${nav-stock} 分 = ${nav} 分 · 现金权重 ${pct(nav-stock,nav)}（费前）`,
      `双边换手 ${pct(gross,nav)} → ${pct(traded,nav)} · 估费 ${fee} 分`,
      issues.length ? '待核：'+issues.join('、') : '仅核对所列条件，容量仍须复核。'];
  }

  function net(f) {
    const funds = integer(f.funds), reserve = integer(f.reserve);
    const data = rows(f.legs,6).map(([name,quota,qty,change,filled,fee]) =>
      ({name, quota:integer(quota), qty:integer(qty), change:signed(change), filled:signed(filled), fee:integer(fee)}));
    require(data.length && unique(data.map(r=>r.name)), '缺少策略或策略重复。');
    const budget = sum(data,r=>r.quota);
    require(budget+reserve<=funds, '策略预算与现金合计超过账户额度。');
    const held = sum(data,r=>r.qty), change = sum(data,r=>r.change), pending = signed(f.pending);
    const actual = signed(f.actual), fees = integer(f.fees);
    const qtyGap = actual-sum(data,r=>r.filled), feeGap = fees-sum(data,r=>r.fee);
    const lines = [`预算 ${budget} + 留存现金 ${reserve} · 未分配 ${funds-budget-reserve} 分`,
      `原分账 ${held} 股 · 合计变化 ${change} 股 · 手填合计 ${held+change} 股 · 扣除在途后差额 ${change-pending} 股`,
      `成交分摊差额 ${qtyGap} 股 · 费用差额 ${feeGap} 分`];
    const invalid = data.some(r=>r.qty+r.change<0 || r.qty+r.filled<0 ||
      (r.filled && (r.filled*actual<=0 || r.filled*r.change<=0 || Math.abs(r.filled)>Math.abs(r.change))) ||
      (!r.filled && r.fee));
    const conflict = n => n && (n*change<=0 || Math.abs(n)>Math.abs(change));
    const issue = invalid || conflict(pending) || conflict(actual) || qtyGap || feeGap || (!actual && fees);
    lines.push(issue ? '分账、方向或余量冲突，保留原分账' : !actual ? '无成交，不做内部转移' : '仅按手填成交核对归属');
    return lines.concat(data.map(r=>`${r.name} · 原有 ${r.qty} 股 · 核对后 ${issue?r.qty:r.qty+r.filled} 股`));
  }

  function difference(f, cache) {
    require(f.account && f.account===f.owner, '账户不符。');
    require(f.instrument && f.instrument!=='-', '缺少证券永久 ID。');
    require(f.config && f.config===f.latest && f.old===f.current, '配置或实际持仓已变，需重新核对。');
    require(f.risk==='已核对', '人工和目标来源均须核对风险条件。');
    require(clock(f.decision)<clock(f.first) && clock(f.first)<=clock(f.checked), '判断与首次允许时点冲突，或尚未到允许时点。');
    require(clock(f.checked)<clock(f.valid), '已过期。');
    const price=integer(f.price,1), cap=integer(f.cap,1);
    require(price<=cap, '价格越界，单次条件下允许成交 0 股。');
    const gap=integer(f.want)-integer(f.current), open=signed(f.open);
    require(price*integer(f.want)===integer(f.amount),'股数与参考金额不符，需重新核对。');
    require(!open || (gap*open>0 && Math.abs(open)<=Math.abs(gap)), '挂单反向或超过需求。');
    const need=gap-open;
    require(need % integer(f.lot,1)===0, '交易单位有余数，禁止自动舍入。');
    require(need*price<=integer(f.free), '可用资金不足。');
    require(f.key, '缺少指令对照编号。');
    const {checked, ...body}=f;
    const stamp=repeat(cache, JSON.stringify([f.account,f.key]), body);
    return [stamp, `原差额 ${gap} 股 · 有效挂单 ${open} 股 · 剩余差额 ${need} 股`, '仅保留本页对照，不创建意图。'];
  }

  function history(f) {
    const qty=integer(f.original,1), start=integer(f.start);
    let seq=0, last=-1, total=0, state='待查', stopped=false;
    const lines=[];
    for (const [n,t,action,q] of rows(f.log,4)) {
      const at=clock(t), delta=integer(q);
      const valid = !stopped && integer(n,1)===seq+1 && at>=last &&
        (action==='接受' && !seq && !delta || action==='拒绝' && !seq && !delta ||
         ['已接受','部分成交'].includes(state) &&
         (action==='成交' && delta>0 && total+delta<=qty || action==='撤销' && !delta));
      if (!valid) stopped=true;
      else {
        seq++; last=at; total+=delta;
        state=action==='成交' ? (total===qty?'全部成交':'部分成交') : '已'+action;
      }
      lines.push(`#${n} ${t} · ${action} ${q} · ${valid?state:'待核，未改变原状态'}`);
    }
    return [...lines, `最后有效状态 ${state} · 已成 ${total}/${qty} 股 · 按已知成交推算持仓 ${start+total} 股`,
      stopped?'事件乱序、缺序或矛盾，请核对原记录。':'未连接账本，仅核对所填买入回报。'];
  }

  function periods(f) {
    const expected=tokens(f.periods), data=rows(f.logs,5);
    require(f.periods && unique(expected) && unique(data.map(r=>r[0])), '期次缺失或重复。');
    const lines=[];
    let common=0, complete=0;
    for (const day of expected) {
      const row=data.find(r=>r[0]===day);
      if (!row || row[1]==='-') { lines.push(day+' 缺批，不沿用上期'); continue; }
      const [,batch,actual,a,b]=row;
      if (actual!==day) { lines.push(day+' 日期错位'); continue; }
      if (a==='-') { lines.push(day+' 首因子缺记录'); continue; }
      integer(a); complete++;
      if (b==='-' || f.compatible!=='一致且范围已确认') lines.push(day+' 仅首因子，效果不可比');
      else {
        common++;
        lines.push(`${day} · ${batch} · 两组手填股数差 ${integer(b)-integer(a)}`);
      }
    }
    for (const [day] of data) if (!expected.includes(day)) lines.push(day+' 不在预设范围');
    return [...lines,`首因子 ${complete}/${expected.length} · 同期可对照 ${common}/${expected.length} · 未评价收益效果`];
  }

  function limits(f, cache) {
    const base=decimal(f.base), adjustment=decimal(f.adjust);
    const active=f.view==='有效软观点' && clock(f.reviewAt)<clock(f.until);
    const line=`观点贡献 ${score(active?adjustment:0)} · 手填分数合计 ${score(base+(active?adjustment:0))}`;
    const x=rate(f.x), y=rate(f.y), max=rate(f.max);
    const a=decimal(f.varA), b=decimal(f.varB), c=decimal(f.cov);
    const issues=[];
    if (integer(f.samples)<integer(f.minimum,2)) issues.push('样本不足');
    if (a<=0 || b<=0 || BigInt(a)*BigInt(b)<BigInt(c)**2n) issues.push('风险矩阵无效');
    if (max*2<100) issues.push('两策略上限不可行');
    if (x+y!==100 || Math.max(x,y)>max) issues.push('手填权重不平或超限');
    const riskA=x*(x*a+y*c), riskB=y*(x*c+y*b);
    const risk=issues.length ? issues.join('、') : riskA+riskB>0 ?
      `方差贡献 A ${pct(riskA,riskA+riskB)} · B ${pct(riskB,riskA+riskB)}` : '总方差为零，贡献不可比';
    cache.set(cache.size, f.view+' · '+line+' · '+risk);
    return ['手填核对历史（观点不改变硬上限）',...Array.from(cache.values()).reverse()];
  }

  const panels=[
    {
      name:'rank', title:'评分批次与并列排名', run:ranking,
      help:'每行填永久 ID、代码、A 分、B 分、资格（合格／未知／不合格）、实持股数。缺项填 -。双因子按同尺度 A 加反向 B。日历只填允许会话，UTC 分钟。首次核对后同批修改内容须换编号。',
      fields:[
        ['expected','预期批次及版本','B1-v1'],['batch','收到批次及版本','B1-v1'],
        ['delivery','到件情况','有明细',['有明细','完整空批','未到']],['k','核对席数 K','3'],
        ['visible','评分可见时点','2026-03-06T21:06Z'],['at','判断时点','2026-03-06T21:10Z'],
        ['expiry','评分失效时点','2026-03-10T20:00Z'],['calendar','允许会话时点（空格分隔）','2026-03-06T21:00Z 2026-03-09T13:30Z'],
        ['method','评分方法','仅 A',['仅 A','A 减 B','未定']],['basis','融合可比性','同期限同尺度',['同期限同尺度','期限不同','尺度不明']],
        ['tie','同分次序','旧仓优先再按 ID',['旧仓优先再按 ID','按 ID','未定']],
        ['scores','评分明细（六列）','A AA -1 2 合格 0\nB BB 0 0 合格 0\nC CC -1 1 合格 5\nD DD - 3 未知 0\nE EE - 1 合格 0\nF FF 4 3 不合格 0',6]
      ],
      examples:[['缺批',{delivery:'未到'}],['合法空批',{delivery:'完整空批',scores:'',batch:'B0',expected:'B0'}],
        ['未来分数',{at:'2026-03-06T21:00Z'}],['期限不符',{method:'A 减 B',basis:'期限不同'}]]
    },
    {
      name:'weight', title:'续持、退出、补位与现金', run:weights,
      help:'独立手填，不承接上方排名。每行填 ID、名次、实持股数、单价（美分）、行业、可卖或锁定、成交量、挂单。缺分或未知填 -。整股向下取整，空席现金保留。',
      fields:[
        ['snapshot','持仓快照编号','H1'],['required','预期快照编号','H1'],['fresh','快照时效','有效',['有效','过期']],
        ['policy','分配假设','按空余席位等额',['按空余席位等额','未定']],
        ['nav','净值（分）','100000'],['cash','已结算可用现金（分）','60000'],['budget','股票预算（分）','70000'],
        ['seats','总席数','3'],['buffer','续持缓冲名次','0'],['single','单股上限 %','40'],['sector','行业上限 %','70'],
        ['floor','最低股票比例 %','50'],['participation','最大参与率 %','10'],['small','小幅调整阈值 %','0'],
        ['cost','每万分交易成本','10'],
        ['positions','旧仓与候选明细（八列）','A 1 20 1000 科技 可卖 1000 0\nB 2 0 1000 消费 可卖 1000 0\nC 3 10 1000 消费 可卖 1000 0\nD 4 10 1000 科技 锁定 1000 0',5]
      ],
      examples:[['两股上限不足',{seats:'2',floor:'90',budget:'100000',cash:'100000',
        positions:'A 1 0 1000 科技 可卖 1000 0\nB 2 0 1000 消费 可卖 1000 0'}],
        ['抑制与硬限制冲突',{seats:'2',cash:'49000',budget:'100000',single:'50',small:'2',positions:'A 1 51 1000 科技 可卖 100 0'}],
        ['允许缓冲续持',{buffer:'1'}]]
    },
    {
      name:'net',title:'多策略预算与成交归属',run:net,
      help:'同一账户、同一证券。每行填策略名、额度（分）、原持股、拟变化、分得成交、分得费用（分）。增为正、减为负。在途与成交各自对照原变化，无内部转移。',
      fields:[['funds','账户总额度（分）','20000'],['reserve','额外留存现金（分）','2000'],
        ['pending','账户在途净股数','0'],['actual','账户成交净股数','-1'],['fees','账户实收费用（分）','3'],
        ['legs','策略分账（六列）','价值 10000 4 2 0 0\n短期 8000 3 -3 -1 3',3]],
      examples:[['无成交',{actual:'0',fees:'0',legs:'价值 10000 4 2 0 0\n短期 8000 3 -3 0 0'}],
        ['总额相同但归属错误',{legs:'价值 10000 4 2 -1 3\n短期 8000 3 -3 0 0'}],['预算超限',{funds:'19000'}]]
    },
    {
      name:'gap',title:'挂单差额与防重',run:difference,
      help:'仅检查手填差额。挂单填未成交余量，卖出为负。相同账户与编号只在本页保留一份对照。价格单位为美分。',
      fields:[['account','请求账户','A'],['owner','快照账户','A'],['key','指令对照编号','K1'],
        ['instrument','对照证券永久 ID','DEMO-A'],['amount','对照总金额（分）','100000'],
        ['decision','原判断时点','2026-03-06T21:10Z'],['first','首次允许时点','2026-03-09T13:30Z'],
        ['origin','输入来源','目标',['目标','人工']],['config','原配置','V1'],['latest','当前配置','V1'],
        ['old','原记录实持股数','60'],['current','当前实持股数','60'],['want','手填对照股数','100'],
        ['open','未成交余量','20'],['lot','交易单位（股）','1'],['price','当前单价（分）','1000'],
        ['cap','价格上限（分）','1050'],['free','剩余可用资金（分）','21100'],['risk','风险条件（人工声明）','已核对',['未知','已核对']],
        ['checked','复核时点','2026-03-09T14:00Z'],['valid','条件失效时点','2026-03-09T15:00Z']],
      examples:[['原单已成五股',{old:'65',current:'65',open:'15',key:'K2'}],['价格越界',{price:'1051'}],['人工缺风控',{origin:'人工',risk:'未知'}]]
    },
    {
      name:'events',title:'成交与旧回报核对',run:history,
      help:'每行填连续序号、UTC 时间、接受／成交／拒绝／撤销、本次新增成交股数。异常之后的回报仅展示。',
      fields:[['original','原买入数量','10'],['start','期初实持股数','0'],
        ['log','回报明细（四列）','1 2026-03-09T14:00Z 接受 0\n2 2026-03-09T14:01Z 成交 4',4]],
      examples:[['全成后迟到旧回报',{log:'1 2026-03-09T14:00Z 接受 0\n2 2026-03-09T14:01Z 成交 10\n1 2026-03-09T14:00Z 接受 0'}]]
    },
    {
      name:'period',title:'逐期完整性与双因子对照',run:periods,
      help:'每行填计划期、批号、记录期、首组股数、第二组股数。用 - 标缺件。只对照输入，不判断策略效果。',
      fields:[['periods','预设期次（空格分隔）','2026-01 2026-02'],
        ['compatible','期限、成本、权重与范围','一致且范围已确认',['一致且范围已确认','不一致或未确认']],
        ['logs','逐期记录（五列）','2026-01 Q1 2026-01 10 15\n2026-02 Q2 2026-02 12 9',3]],
      examples:[['漏批与日期错位',{logs:'2026-01 Q1 2026-02 10 15'}],['无共同范围',{compatible:'不一致或未确认'}]]
    },
    {
      name:'risk',title:'观点撤回与双策略风险复核',run:limits,
      help:'软观点仅作手填加分。另按同一期限、全额分配的两项权重检查方差贡献，不运行优化器。',
      fields:[['base','原分数','3'],['adjust','软观点加分','2'],['view','观点状态','有效软观点',['有效软观点','撤回','硬约束不加分']],
        ['reviewAt','观点复核时点','2026-03-09T14:00Z'],['until','观点到期时点','2026-03-10T14:00Z'],
        ['x','策略 A 权重 %','60'],['y','策略 B 权重 %','40'],['max','各策略上限 %','60'],
        ['varA','A 方差','0.04'],['varB','B 方差','0.09'],['cov','协方差','0.01'],
        ['samples','样本数量','60'],['minimum','最小样本量','30']],
      examples:[['撤回原观点',{view:'撤回'}],['声称成功但超限',{x:'65',y:'35'}],['无效风险矩阵',{cov:'1'}]]
    }
  ];

  checks.portfolio = (root,{esc}) => {
    const get = id => root.querySelector(`[data-allocation="${id}"]`);
    function field([id,label,,kind]) {
      const attr=`data-allocation="${id}" autocomplete="off" spellcheck="false"`;
      const control = Array.isArray(kind) ? `<select ${attr}>${kind.map(s=>`<option>${s}</option>`).join('')}</select>` :
        kind ? `<textarea ${attr} rows="${kind}"></textarea>` : `<input ${attr}>`;
      return `<label class="field">${label}${control}</label>`;
    }
    const button = (id,label,style='small') => `<button type="button" class="btn ${style}" data-allocation="${id}">${label}</button>`;
    root.innerHTML = `<section class="panel"><div class="panel-h"><h2>组合手填核对</h2><span class="badge warn">隔离 · 合成示例</span></div>
      <p class="muted">各区独立，点击示例会替换该区输入。只核对手填值，不接入榜单、仓位或交易系统。离页清空。</p>
      ${panels.map(({name,title,fields,examples,help},i)=>`<details ${i?'':'open'}><summary>${title}</summary>
        <p class="muted">${help}</p><div class="row">${button(name+'Demo','合成示例 · '+title)}
        ${examples.map(([label],j)=>button(name+j,label)).join('')}</div>
        <div class="grid2">${fields.filter(a=>typeof a[3]!=='number').map(field).join('')}</div>
        ${fields.filter(a=>typeof a[3]==='number').map(field).join('')}
        <div class="row">${button(name+'Check','核对 · '+title,'primary')}${button(name+'Clear','清空 · '+title)}</div>
        <div role="status" data-allocation="${name}Out"></div></details>`).join('')}</section>`;
    for (const {name,fields,run,examples} of panels) {
      const cache=new Map(), out=get(name+'Out');
      const edited=()=>{out.textContent='输入已变化，请重新核对。';};
      function check() {
        const values=Object.fromEntries(fields.map(([id])=>[id,get(id).value.trim()]));
        try {
          out.innerHTML=run(values,cache).map(line=>`<p>${esc(line)}</p>`).join('');
        } catch (err) {
          out.textContent='待核 · '+err.message;
        }
      }
      function load(values) {
        for (const [id,,sample] of fields) get(id).value=values[id] ?? sample;
        check();
      }
      for (const [id] of fields) get(id).oninput=edited;
      get(name+'Check').onclick=check;
      get(name+'Demo').onclick=()=>load({});
      examples.forEach(([,values],i)=>{get(name+i).onclick=()=>load(values);});
      get(name+'Clear').onclick=()=>{
        for (const [id,,,kind] of fields) get(id).value=Array.isArray(kind)?kind[0]:'';
        cache.clear();
        out.textContent='本区对照与留痕已清空。';
      };
    }
  };
})();
