;(() => {
  'use strict';
  const checks = window.PortalChecks ??= {};
  const kinds = ['买入','卖出','拆并股','分红','结算','入金','出金','冻结','解冻','更正费用'];
  const trade = e => e.kind === '买入' || e.kind === '卖出';
  const requireField = (ok, why) => { if (!ok) throw new Error(why); };
  const sum = (rows, field) => rows.reduce((n,r) => n+r[field], 0n);
  function money(n) {
    const x = n < 0n ? -n : n;
    return (n < 0n ? '−' : '') + (x/100n) + '.' + String(x%100n).padStart(2,'0');
  }
  function cents(value, label) {
    requireField(/^\d{1,16}(\.\d{1,2})?$/.test(value), label + '须是非负金额，最多两位小数');
    const [a,b=''] = value.split('.');
    return BigInt(a+b.padEnd(2,'0'));
  }
  function integer(value, label) {
    requireField(/^\d{1,14}$/.test(value), label + '须是非负整数');
    return BigInt(value);
  }
  function date(value, label) {
    const d = new Date(value + ':00Z');
    requireField(Number.isFinite(d.getTime()) && d.toISOString().slice(0,16) === value, label + '缺失或无效');
    return value;
  }

  // The opening lot and each purchase keep their own remaining cost in cents.
  function fold(o, active) {
    let cash = cents(o.cash,'期初现金'), held = 0n, pending = 0n, fees = 0n, deviation = 0n;
    const qty = integer(o.qty,'期初股数'), cost = cents(o.cost,'期初总成本');
    requireField(qty || !cost, '期初零持仓不能有成本');
    const lots = qty ? [{qty,cost}] : [];
    const due = new Map(), rows = [];
    const ordered = [...active].sort((a,b) => a.effective.localeCompare(b.effective) || a.seq-b.seq);
    for (const e of ordered) {
      const before = cash;
      const label = '第 '+e.seq+' 笔 '+e.id+' · ';
      const check = (ok, why) => requireField(ok, label+why);
      const amount = () => cents(e.amount,label+'金额');
      let note = '';
      if (trade(e)) {
        const n = integer(e.n,label+'成交股数'), fee = cents(e.fee,label+'费用');
        const price = cents(e.price,label+'原始成交价'), ref = cents(e.ref,label+'参考价');
        check(n ? price && ref : !fee, n ? '成交价和参考价须为正' : '零成交不得收取成交费');
        const buy = e.kind === '买入', delta = n*(price-ref)*(buy ? 1n : -1n);
        deviation += delta;
        fees += fee;
        cash += (buy ? -n : n)*price-fee;
        note = '费用 '+money(fee)+' · 参考偏差 '+money(delta);
        if (!n) note = '零成交，无成交费';
        else if (buy) lots.push({qty:n, cost:n*price});
        else {
          check(n <= sum(lots,'qty'), '卖出超过持仓');
          let left = n;
          while (left) {
            const lot = lots[0], used = lot.qty < left ? lot.qty : left;
            lot.cost -= lot.cost*used/lot.qty;
            lot.qty -= used;
            left -= used;
            if (!lot.qty) lots.shift();
          }
          check(n*price >= fee, '费用高于卖出金额');
          due.set(e.id,n*price-fee);
          pending += n*price-fee;
        }
      } else if (e.kind === '拆并股') {
        if (e.effective > o.cut) note = '未来行动，未生效';
        else {
          check(e.policy, '行动依据缺失，待处理');
          const a = integer(e.num,label+'新股数'), b = integer(e.den,label+'旧股数');
          check(a && b,'拆并比例须为正');
          for (const lot of lots) {
            check(lot.qty*a%b === 0n,'涉及碎股，缺处置条款，待处理');
            lot.qty = lot.qty*a/b;
          }
          note = b+' 拆并为 '+a+' · 总成本不变';
        }
      } else if (e.kind === '分红') {
        check(e.policy, '分红条款缺失，待处理');
        const net = amount()*sum(lots,'qty');
        pending += net;
        cash += net;
        due.set(e.id,net);
        note = '已确认每股净分红 '+money(amount());
      } else if (e.kind === '结算') {
        check(due.has(e.link) && due.get(e.link) === amount(), '结算引用或金额不符，或已结算');
        pending -= amount();
        due.delete(e.link);
        note = '结清 '+e.link+' · 不重复加现金';
      } else {
        const a = amount();
        if (e.kind === '冻结') held += a;
        if (e.kind === '解冻') held -= a;
        if (e.kind === '入金') cash += a;
        if (e.kind === '出金') cash -= a;
      }
      check(held >= 0n && cash-pending >= held, '可用资金不足或解冻超额');
      rows.push({e,note,delta:cash-before,cash,qty:sum(lots,'qty'),cost:sum(lots,'cost'),pending,held});
    }
    const shares = sum(lots,'qty');
    const mark = o.mark ? cents(o.mark,'期末估值价') : null;
    requireField(mark !== 0n || shares === 0n, '持仓估值价为零，须核对依据');
    const nav = mark == null ? null : cash + shares*mark;
    return {cash,qty:shares,cost:sum(lots,'cost'),fees,deviation,pending,held,available:cash-pending-held,nav,rows};
  }

  function replay(o, events) {
    requireField(o.account && o.security && o.source,'请填写账户、证券永久 ID 和期初依据');
    requireField(o.confirm === '已确认原始事件','仅限已确认原始事件，未确认或复权资料不可入账');
    requireField(/^[A-Z]{3}$/.test(o.currency),'缺少三字币种，无法核算');
    date(o.cut,'核对截止');
    requireField(events.length,'没有已确认事件，不能推断为零仓位');
    const active = [], seen = new Map(), heads = new Map(), trace = [];
    let last = '', upper = 0;
    for (const row of events) {
      const {seq:raw,...data} = row;
      const seq = Number(integer(raw,'序号'));
      const e = {...data,seq};
      requireField(e.id && kinds.includes(e.kind),'序号 '+seq+' 缺事件编号或类型');
      const prior = seen.get(e.id);
      if (prior) requireField(prior.body === JSON.stringify(data), e.id+' 同编号内容冲突，不能覆盖');
      if (prior && prior.seq === seq) {
        trace.push(e.id+' 原样重放，忽略');
        continue;
      }
      requireField(seq === upper+1, '缺事件或顺序冲突，应为序号 '+(upper+1)+'，收到 '+seq);
      upper = seq;
      if (prior) {
        trace.push(e.id+' 重复送达，未重复入账');
        continue;
      }
      seen.set(e.id,{seq,body:JSON.stringify(data)});
      requireField(date(e.time,e.id+' 事件时间') >= last && e.time <= o.cut, e.id+' 时间倒序或晚于截止');
      last = e.time;
      if (trade(e) || ['拆并股','分红'].includes(e.kind))
        requireField(e.sid === o.security, e.id+' 证券身份未知或不符');
      if (e.kind === '更正费用') {
        const index = heads.get(e.link), prev = active[index];
        requireField(prev && e.reason, e.id+' 缺更正理由，或未引用最新成交版本');
        fold(o,active);
        cents(e.fee,'更正费用');
        active[index] = {...prev,fee:e.fee,corrected:e.id};
        heads.delete(e.link);
        heads.set(e.id,index);
        trace.push('#'+seq+' '+e.time+' · '+e.link+' → '+e.id+' · 费用 '+prev.fee+' → '+e.fee+' · '+e.reason);
      } else {
        if (trade(e)) heads.set(e.id,active.length);
        e.effective = e.kind === '拆并股' ? date(e.effect,e.id+' 生效时间') : e.time;
        requireField(e.effective >= e.time, e.id+' 生效早于登记，待核对');
        active.push(e);
      }
    }
    requireField(integer(o.upper,'截止序号') === BigInt(upper),'截止序号与事件不符，无法完整回放');
    return {...fold(o,active),trace};
  }

  const opening = {account:'账户标识',security:'证券永久 ID',source:'期初依据编号',currency:'币种（三字代码）',
    cash:'期初已结算现金',qty:'期初股数',cost:'期初持仓总成本',cut:'核对截止时间',upper:'截止事件序号',
    mark:'期末每股估值价',calendar:'结算日历版本',feeRule:'最低费及税费规则版本'};
  const closing = {statement:'对账来源编号',stamp:'对账单截止时间',balance:'对账单现金',shares:'对账单股数',
    charges:'对账单费用',equity:'对账单净值',unsettled:'对账单待结算',reserved:'对账单冻结',risk:'单股风险上限（%）'};
  const names = {seq:'序号',id:'来源事件号',time:'已确认时间',kind:'事件类型',sid:'证券永久 ID',n:'成交股数',
    price:'成交价',fee:'费用',ref:'参考价',effect:'行动生效时间',num:'新股数',den:'旧股数',policy:'行动条款编号',
    link:'引用事件号',amount:'金额',reason:'更正理由'};
  function eventKeys(kind) {
    const keys = ['seq','id','time','kind'];
    if (trade({kind})) return keys.concat('sid','n','price','fee','ref');
    if (kind === '拆并股') return keys.concat('sid','effect','num','den','policy');
    if (kind === '分红') return keys.concat('sid','amount','policy');
    if (kind === '更正费用') return keys.concat('link','fee','reason');
    return kind === '结算' ? keys.concat('link','amount') : keys.concat('amount');
  }
  const examples = ['买入与重复送达','卖出与偏差','买入及拆股','更正追溯','同号冲突','顺序错乱','未来拆股','旧版争用','截止错位'];
  function sample(i) {
    const time = m => '2025-06-03T10:'+String(m).padStart(2,'0');
    const o = {account:'合成账户',security:'SYN-A',source:'样例期初',confirm:'已确认原始事件',currency:'USD',cash:'1000',qty:'0',cost:'0',
      cut:time(30),upper:'2',mark:'10',calendar:'合成日历',feeRule:'合成费率含税',statement:'合成对账单',stamp:time(30),
      balance:'959',shares:'4',charges:'1',equity:'999',unsettled:'0',reserved:'0',risk:'25'};
    const a = {seq:'1',id:'F1',time:time(1),kind:'买入',sid:o.security,n:'4',price:'10',fee:'1',ref:'10'};
    let b = {...a,seq:'2'};
    if (i === 1) {
      Object.assign(o,{qty:'20',cost:'160',balance:'1039',shares:'16',equity:'1199',unsettled:'39',upper:'1'});
      Object.assign(a,{kind:'卖出',ref:'10.25'});
      b = null;
    }
    if (i === 2 || i === 6) {
      a.n = '10';
      Object.assign(o,{balance:'899',shares:i===2?'20':'10',mark:i===2?'5':'10'});
      b = {seq:'2',id:'A1',kind:'拆并股',time:time(2),sid:o.security,effect:time(i===2?3:45),num:'2',den:'1',policy:'合成拆股条款'};
    }
    if (i === 3) {
      b = {seq:'2',id:'C1',kind:'更正费用',time:time(5),link:'F1',fee:'0.20',reason:'合成费用回单修订'};
      Object.assign(o,{balance:'959.80',charges:'0.20',equity:'999.80'});
    }
    if (i === 4) b.price = '11';
    if (i === 5) Object.assign(b,{seq:'3',id:'F3'});
    if (i === 8) o.stamp = time(20);
    return {o,events:b?[a,b]:[a]};
  }
  const serial = value => JSON.stringify(value, (_,x) => typeof x === 'bigint' ? String(x) : x);
  function compare(o,r) {
    const issues = [];
    if (!o.feeRule || !o.calendar) issues.push('缺最低费及税费规则或结算日历，净结果及可用额待核');
    if (!o.statement || !o.stamp) return [...issues,'缺对账来源或截止，尚不可比'];
    if (o.cut !== date(o.stamp,'对账单截止')) return [...issues,(o.stamp < o.cut ? '陈旧快照 · ' : '')+'截止不一致，不可比'];
    for (const [key,actual] of Object.entries({balance:r.cash,shares:r.qty,charges:r.fees,equity:r.nav,unsettled:r.pending,reserved:r.held})) {
      if (!o[key] || actual == null) { issues.push(closing[key]+' 缺证'); continue; }
      const count = key === 'shares';
      const diff = actual - (count ? integer : cents)(o[key],closing[key]);
      if (diff) issues.push(closing[key]+'差异 '+(count ? diff : money(diff)));
    }
    return issues;
  }

  checks.holdings = (root,{esc}) => {
    let saved = null, version = 1, category = '人工核对', current = null;
    const el = key => root.querySelector(`[data-ledger="${key}"]`);
    const button = (key,title) => `<button type="button" class="btn small" data-ledger="${key}">${title}</button>`;
    function field(key,label,value='',options=null) {
      const attrs = `data-ledger="${key}" autocomplete="off" spellcheck="false"`;
      const type = /^(cut|stamp)$|-(time|effect)$/.test(key) ? 'datetime-local' : 'text';
      return `<label class="field">${label}${options ?
        `<select ${attrs}>${options.map(x=>`<option${x===value?' selected':''}>${esc(x)}</option>`).join('')}</select>` :
        `<input type="${type}" ${attrs} value="${esc(value)}">`}</label>`;
    }
    function group(labels) {
      return '<div class="row">'+Object.entries(labels).map(([k,label]) => field(k,label)).join('')+'</div>';
    }
    root.innerHTML = `<details class="panel"><summary>已确认事件核对 · 现金、持仓与更正</summary>
      <p class="muted">单账户、单证券、同币种，所有时间为 UTC。仅录入已确认的原始事件，不发送订单。草案仅在本面板内存，离开清空。</p>
      <div class="panel-h"><span class="badge warn" data-ledger="category">人工核对</span>${button('reset','清空并手填')}</div>
      <p>合成示例与反例（载入会重置本面板草案）</p>
      <div class="row">${examples.map((x,i)=>button('sample'+i,x)).join('')}</div>
      <details data-ledger="start"><summary>① 期初、费用与核对截止</summary>${group(opening)}
        <p class="muted">金额按币种的百分之一核对，股数限整数。期初为一个已结算批次，不含冻结或待结算款。</p></details>
      <details open><summary>② 已确认事件 · 按序号连续填写</summary>
        ${field('confirm','手填事件证据状态','待核',['待核','已确认原始事件','含复权资料'])}
        <p class="muted">同一来源号只计一次。买入成本不含单列费用，卖出按先进先出。卖出净款与分红待结算，结算需引用来源号并填写全额。更正费填写替换后的总额。</p>
        <div data-ledger="events"></div><div class="row">${button('add','追加事件行')}${button('remove','移除末行')}</div></details>
      <details><summary>③ 对账单与风险上限（选填）</summary>${group(closing)}</details>
      <div class="row">${button('run','核对并重复回放')}${field('filter','筛选核对轨迹（事件号或类型）')}</div>
      <div data-ledger="result" role="status"></div><div data-ledger="rows"></div>
      <details><summary>④ 草案版本冲突检查</summary>
        <p class="muted">仅验证本页草案前提。固定保管人甲，另一人可读旧版。留存后仅允许追加事件，不能改写原件。版本留存不表示对账通过。</p>
        <div class="row">${field('writer','草案操作人','甲',['甲','乙'])}${field('right','手填保管状态','有效',['有效','已失效'])}
          ${field('version','请求基于版本号','1')}${button('read','重读当前版本号')}${button('keep','留存本页核对版本')}</div>
        <p data-ledger="message" role="status"></p><div data-ledger="saved"></div></details></details>`;

    let count = 0;
    const eventAt = i => {
      const kind = el(i+'-kind').value;
      return Object.fromEntries(eventKeys(kind).map(k=>[k,el(i+'-'+k)?.value.trim() ?? '']));
    };
    const entries = () => Array.from({length:count},(_,i)=>eventAt(i+1));
    function draw(events) {
      count = events.length;
      el('events').innerHTML = events.map((e,index) => {
        const i = index+1;
        return `<div class="row">${eventKeys(e.kind).map(k => field(i+'-'+k,
          '第 '+i+' 笔 · '+(k==='amount' && e.kind==='分红'?'每股净分红':names[k]),
          e[k], k==='kind'?kinds:null)).join('')}</div>`;
      }).join('');
      for (let i=1;i<=count;i++) el(i+'-kind').onchange = () => {
        const events = entries();
        const row = events[i-1];
        events[i-1] = {id:row.id,kind:row.kind,time:row.time,seq:row.seq,sid:el('security').value};
        draw(events);
        invalidate();
      };
      el('remove').disabled = !count;
    }
    function invalidate() {
      current = null;
      el('result').textContent = '输入已变化，请重新核对。';
      el('rows').innerHTML = '';
      el('message').textContent = '';
    }
    function renderRows() {
      if (!current) return;
      const q = el('filter').value.trim().toLowerCase();
      const {rows,trace} = current.r;
      const hits = rows.filter(({e})=>[e.id,e.kind,e.link,e.corrected].some(x=>x?.toLowerCase().includes(q)));
      el('rows').innerHTML = `<div class="table-wrap"><table aria-label="已确认事件核对轨迹">
        <thead><tr><th>序号 / 来源</th><th>生效 UTC</th><th>事件</th><th>现金变化</th><th>现金</th><th>股数</th>
        <th>总成本</th><th>待结算</th><th>冻结</th><th>说明</th></tr></thead><tbody>
        ${hits.map(({e,note,delta,cash,qty,cost,pending,held})=>`<tr><td>${e.seq} · ${esc(e.id)}</td>
          <td>${esc(e.effective)}</td><td>${esc(e.kind)}</td><td>${money(delta)}</td><td>${money(cash)}</td>
          <td>${qty}</td><td>${money(cost)}</td><td>${money(pending)}</td><td>${money(held)}</td>
          <td>${esc(note)} ${e.corrected?'更正依据 '+esc(e.corrected):''}</td></tr>`).join('')}
        </tbody></table></div>${hits.length?'':'<p>无匹配事件。</p>'}
        ${trace.filter(t=>t.toLowerCase().includes(q)).map(t=>'<p>'+esc(t)+'</p>').join('')}`;
    }
    function run() {
      current = null;
      el('rows').innerHTML = '';
      const o = Object.fromEntries(Object.keys({...opening,...closing}).map(k=>[k,el(k).value.trim()]));
      o.confirm = el('confirm').value;
      const events = entries();
      try {
        const r = replay(o,events);
        requireField(serial(r) === serial(replay(o,events)), '两次回放冲突，不能留存');
        const issues = compare(o,r);
        const source = o.account+' · '+o.security+' · '+o.cut+' UTC · 截至 #'+o.upper+' · '+o.currency;
        const totals = '账面现金 '+money(r.cash)+' · 持仓 '+r.qty+' 股 · 总成本 '+money(r.cost)+' · 费用 '+money(r.fees)+
          ' · 净值 '+(r.nav==null?'缺估值价':money(r.nav));
        let risk = '未核对风险上限';
        if (o.risk) {
          const limit = cents(o.risk,'风险上限');
          requireField(limit<=10000n,'风险上限不得超过 100%');
          if (!issues.length && r.nav>0n) risk = (r.nav-r.cash)*10000n > r.nav*limit ? '超过手填单股上限' : '未超过手填单股上限';
        }
        el('result').innerHTML = `<p>${esc(category)} · ${esc(source)} · 两次回放一致</p><p><b>${esc(totals)}</b></p>
          <p>待结算 ${money(r.pending)} · 已结算 ${o.calendar?money(r.cash-r.pending):'待核'} · 冻结 ${money(r.held)} · 可用 ${o.calendar&&o.feeRule?money(r.available):'待核'}
          · 参考偏差 ${money(r.deviation)}（不再扣款）</p>
          <p>对账依据 ${esc(o.statement||'未提供')} · ${issues.length?'核算减对账单 · '+esc(issues.join('；')):'所填期末项目一致'} · ${risk}</p>`;
        current = {o,events,r,source,totals,status:issues.length?'差异或缺证待核':'所填期末项目一致'};
        renderRows();
      } catch (error) {
        el('result').textContent = '核对中止 · '+error.message+'。不展示推算余额。';
      }
    }
    function load(i) {
      const {o,events} = i == null ? {o:{},events:[{seq:'1',kind:'买入'}]} : sample(i);
      category = i == null ? '人工核对' : '合成示例 · '+examples[i];
      el('category').textContent = category;
      for (const k of Object.keys({...opening,...closing})) el(k).value = o[k]||'';
      el('confirm').value = o.confirm || '待核';
      el('filter').value = '';
      el('start').open = i == null;
      el('saved').innerHTML = '';
      saved = null;
      version = 1;
      el('writer').value = '甲';
      el('right').value = '有效';
      el('version').value = '1';
      draw(events);
      invalidate();
      if (i != null) run();
      else el('result').textContent = '等待手填已确认事件。';
    }
    function keep() {
      const message = el('message');
      if (el('version').value !== String(version)) {
        message.textContent = '版本冲突 · 当前 V'+version+'，请重读。未覆盖原版。';
        return;
      }
      if (el('writer').value !== '甲' || el('right').value !== '有效') {
        message.textContent = '保管人不符或已失效，未覆盖原版。';
        return;
      }
      run();
      if (!current) { message.textContent = '核对中止，未留存。'; return; }
      const {o,events,source,totals} = current;
      if (saved) {
        const fixed = ['account','security','source','currency','cash','qty','cost','calendar','feeRule'];
        if (fixed.some(k=>o[k]!==saved.o[k]) || o.cut < saved.o.cut ||
            serial(events.slice(0,saved.events.length)) !== serial(saved.events)) {
          message.textContent = '重放冲突 · 期初或原事件改变，须追加更正。';
          return;
        }
        if (events.length === saved.events.length || o.upper === saved.o.upper) {
          message.textContent = '没有新增事件序号，保留 V'+version;
          return;
        }
      }
      saved = {o,events};
      version++;
      el('saved').innerHTML += '<p>V'+version+' · '+esc(category)+' · '+esc(source)+' · '+esc(totals)+' · '+esc(current.status)+'</p>';
      message.textContent = '已留存隔离草案 V'+version+'。再次操作前请重读版本号。';
    }
    el('run').onclick = run;
    el('reset').onclick = ()=>load(null);
    el('keep').onclick = keep;
    el('read').onclick = () => {
      el('version').value = String(version);
      el('message').textContent = '已读取 V'+version;
    };
    el('add').onclick = () => {
      const before = entries();
      const next = String(count+1);
      draw([...before,{seq:next,kind:'买入',sid:el('security').value}]);
      if (el('upper').value === String(count-1)) el('upper').value = next;
      invalidate();
    };
    el('remove').onclick = () => {
      draw(entries().slice(0,-1));
      if (el('upper').value === String(count+1)) el('upper').value = String(count);
      invalidate();
    };
    examples.forEach((_,i)=>{ el('sample'+i).onclick = () => {
      load(i);
      if (i===7) { keep(); keep(); el('message').closest('details').open = true; }
    }; });
    root.oninput = ({target}) => {
      if (target === el('filter')) renderRows();
      else if (![el('version'),el('writer'),el('right')].includes(target)) invalidate();
    };
    load(null);
  };
})();
