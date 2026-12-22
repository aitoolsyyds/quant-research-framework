;(() => {
  'use strict';
  // Only local editors. Never infer a draft from arbitrary controls in #content.
  const drafts = new Map();
  let detach;
  const study = (title, keys) => [title, 'study', 'section.panel > [data-study="inputs"]', keys,
    '[data-study="notice"],[data-study="diff"]'];
  const review = (title, keys) => [title, 'entry', '.manual-review > section > details.panel', keys,
    ':scope > [role="status"]'];
  const lab = (title, i, keys) => [title, 'key', '[data-quality-lab] details[data-check="'+i+'"]', keys, '[data-result]'];
  const factor = (title, i, keys) => [title, 'field', '.manual-review details[data-case="'+i+'"]', keys, '[data-answer]'];
  const allocation = (title, keys) => [title, 'allocation', '.manual-review > section.panel > details', keys, '[role="status"]'];
  const forms = {
    personal: [
      study('资金与风险配置','scope currency budget preference quantity positions single gross drawdown expires limitAction drawdownAction'),
      ['新建原则与规则','policy','section.panel > details.dt:not([data-policy])',
        'quote meaning source scope kind rationale rule limits purpose condition expiry rule_scope rule_trigger rule_holding rule_exit rule_costs rule_exception ruleText clause sampleUnit below above',
        '[data-policy="notice"],[data-policy="diff"],[data-policy="parsed"],[data-policy="results"]'],
      review('期限与资金对照','asset ref base currency preview budget asof short long benchmark cap stop rule')
    ],
    quant: [study('策略实验方案','hypothesis version method horizon size weight period pool control forward clock cost benchmark criterion')],
    evolution: [study('失败复盘与假设','source failure hypothesis refute control change criterion evidence review reason')],
    macro: [
      ['行业事件','study','.grid2 > section.panel','industry event date source impact','[data-study="notice"]'],
      review('市场环境与产业链','subject series region period cycle quote now v source at until related other otherRegion otherPeriod effect expires')
    ],
    research: [
      ['财报原文与假设','f','[data-f="editor"] > details:first-of-type',
        'sid series kind ref published available location quote profit profitStart profitEnd profitPeriod profitUnit profitCurrency profitStandard profitBasis revenue revenueStart revenueEnd revenuePeriod revenueUnit revenueCurrency revenueStandard revenueBasis stated oneOff expected counter measure threshold verification owner reviewDate failure from until',
        '[data-f="notice"],[data-f="result"],[data-f="studyResult"]'],
      review('研究问题与引用','id topic period request thesis counter claim evidence ref proof quote revision start available cut event test horizon')
    ],
    opportunities: [review('共同窗口与基准','pool research method eligible rated notEligible missing reference study score both cost')],
    data: [
      lab('修订与历史时点',0,'cutoff proof chain'),
      lab('证券身份与市场日历',1,'at market calendar calendarVersion day session vendor symbol share mapping'),
      lab('单位与财报口径',2,'amount from to currency period end basis'),
      lab('价格与质量缺口',3,'priceDay priceType action expected quotes')
    ],
    factors: [
      factor('定义与手算',0,'ref source version hypothesis formula window direction inputs'),
      factor('历史股票池',1,'day cutoff history members'),
      factor('信号和事后标签',2,'score signal entry price exit known event value shares cash'),
      factor('同池方法对比',3,'period pairs'),
      factor('样本外边界',4,'boundary peek train trials')
    ],
    portfolio: [
      allocation('评分批次与并列排名','expected batch delivery k visible at expiry calendar method basis tie scores'),
      allocation('逐期完整性与双因子','periods compatible logs'),
      allocation('观点与双策略风险','base adjust view reviewAt until x y max varA varB cov samples minimum')
    ]
  };

  function resolve(host, page, [title, attr, selector, keys, output]) {
    const names = keys.split(' ');
    const boxes = [...host.querySelectorAll(selector)].filter(box => box.querySelector('[data-'+attr+'="'+names[0]+'"]'));
    if (boxes.length !== 1) return;
    const box = boxes[0], panel = box.closest('.panel');
    if (!panel || box.closest('[hidden], [inert], form')) return;
    const fields = [...box.querySelectorAll('input,textarea,select')].filter(f => names.includes(f.dataset[attr]));
    if (fields.length !== names.length || fields.some((f,i) =>
      f.dataset[attr] !== names[i] || !f.matches('label.field > :is(input,textarea,select)') ||
      f.form || f.name || f.id || f.readOnly || Object.keys(f.dataset).length !== 1 ||
      f.matches(':disabled') || f.closest('[hidden],[inert],[aria-disabled="true"],[aria-readonly="true"]') ||
      !['text','date','datetime-local','textarea','select-one'].includes(f.type))) return;
    // These identities belong to the current editor. Never capture or replace them.
    const scope = panel.closest('section:not(.panel)') || panel;
    const empty = selector => {
      const nodes = scope.querySelectorAll(selector);
      return nodes.length === 1 && nodes[0].value === '';
    };
    let blocked = '';
    if (attr === 'policy' && !['version','alias','owner','strategy','portfolio','mode'].every(k => empty('[data-policy="'+k+'"]')))
      blocked = '仅支持新建原则。组合身份、归属、策略、模式和账户别名须留空。';
    if (attr === 'f' && (!empty('[data-f="asof"]') || panel.querySelector('[data-f="save"]:disabled')))
      blocked = '回看或留存期间无法操作草案。';
    if (attr === 'study' && !empty(page === 'macro' ? '[data-study="candidate"]' : '[data-study="target"]'))
      blocked = page === 'macro' ? '请先取消关联证券。' : '请将比较对象切回当前输入。';
    if (page === 'research' && attr === 'entry' && !empty('[data-entry="action"]'))
      blocked = '请先将复核动作设为未选择。';
    const schema = JSON.stringify(fields.map(f => [f.dataset[attr], f.type, f.maxLength,
      f.options && Array.from(f.options, o => [o.value, o.disabled])]));
    const resultScope = attr === 'study' ? scope : ['policy','f'].includes(attr) ? panel : box;
    return {id:page+'/'+title, title, fields, schema, blocked, output, scope:resultScope};
  }

  function valid(fields, values) {
    return fields.every((f,i) => {
      const v = values[i];
      if (f.validity.badInput || (f.maxLength >= 0 && v.length > f.maxLength)) return false;
      if (f.options) return [...f.options].filter(o => o.value === v && !o.disabled).length === 1;
      const probe = f.cloneNode();
      probe.value = v;
      return probe.value === v && (!v || probe.validity.valid);
    });
  }

  window.PortalDrafts = (root, page) => {
    detach?.();
    const doc = root?.ownerDocument;
    const main = root?.closest('#main');
    const host = main?.querySelector(':scope > #business');
    const formal = root?.parentElement;
    const current = () => root.isConnected && root.id === 'content' && formal.id === 'formal' &&
      formal.parentElement === main && formal.hidden && root.parentElement === formal &&
      host.isConnected && host.parentElement === main && !host.hidden &&
      doc.querySelector('#navigation [aria-current="page"]')?.getAttribute('href') === '#'+page;
    if (!host || !formal || !Object.hasOwn(forms,page) || !current()) return;

    const bar = doc.createElement('section');
    bar.className = 'panel';
    bar.setAttribute('aria-label','本标签页手填草案');
    bar.innerHTML = '<div class="row"><strong>手填草案</strong><select aria-label="选择草案表单" autocomplete="off"></select>' +
      '<button type="button" class="btn small primary">保存草案</button><button type="button" class="btn small">恢复草案</button>' +
      '<button type="button" class="btn small danger">删除草案</button></div>' +
      '<small>仅本标签页，切页可恢复，刷新即丢弃。只保留所选手填区，不含关联、结果或授权。</small><p role="status"></p>';
    const picker = bar.querySelector('select'), status = bar.querySelector('p');
    const [save, restore, remove] = bar.querySelectorAll('button');
    const examples = new WeakMap();
    let groups = [], pending;
    function show(message) {
      pending = null;
      const saved = drafts.has(picker.value);
      const blocked = groups.find(g => g.id === picker.value)?.blocked;
      save.disabled = !!blocked;
      restore.disabled = !!blocked || !saved;
      remove.disabled = !saved;
      status.textContent = blocked || message || (saved ? '有已保存草案，可手动恢复。' : '尚未保存，切页前请先保存。');
    }
    function scan() {
      if (!current()) return cleanup();
      const next = forms[page].map(spec => resolve(host,page,spec)).filter(Boolean);
      if (!next.length) {
        groups = [];
        bar.remove();
        return;
      }
      if (bar.parentElement !== host) host.prepend(bar);
      if (next.length === groups.length && next.every((g,i) =>
        g.id === groups[i].id && g.schema === groups[i].schema && g.blocked === groups[i].blocked &&
        g.scope === groups[i].scope && g.fields.every((f,j) => f === groups[i].fields[j]))) return;
      groups = next;
      const selected = picker.value;
      picker.replaceChildren(...groups.map(g => {
        if (page === 'data' || page === 'factors')
          for (const f of g.fields) if (!examples.has(f)) examples.set(f,f.value);
        const option = doc.createElement('option');
        option.value = g.id;
        option.textContent = g.title;
        return option;
      }));
      picker.value = (groups.find(g => g.id === selected) || groups.find(g => drafts.has(g.id)) || groups[0]).id;
      show();
    }
    function edit(e) {
      const group = groups.find(g => g.fields.includes(e.target));
      if (group) {
        picker.value = group.id;
        show('当前输入尚未保存。');
      } else if (!bar.contains(e.target)) scan();
    }
    function act(e) {
      if (!e.isTrusted || !current() || bar.parentElement !== host) return;
      const group = groups.find(g => g.id === picker.value);
      scan();
      if (!group || !groups.includes(group) || e.currentTarget.disabled) return;
      const {id, fields, schema, scope, output} = group;
      const values = fields.map(f => f.value);
      const saved = drafts.get(id);
      const filled = values.some((v,i) => v.trim() && (!fields[i].options || fields[i].selectedIndex > 0));
      const button = e.currentTarget;
      if (button !== save && !saved) return;
      if (button === save && fields.every((f,i) => examples.get(f) === values[i]))
        return show('当前为预填示例，请修改后再保存。');
      if (button === save && !filled) return show('请先填写内容，空白不会覆盖草案。');
      if (button !== remove && (!valid(fields, values) || (button === restore &&
          (saved.schema !== schema || !valid(fields,saved.values))))) return show('字段、选项或输入无效，未更改。');
      const same = saved && schema === saved.schema && values.every((v,i) => v === saved.values[i]);
      if (same && button !== remove) return show('输入与草案一致。');
      const conflict = button === remove ? '删除草案，保留当前输入' :
        button === save && saved ? '覆盖已保存草案' : button === restore && filled ? '覆盖当前输入' : '';
      const request = JSON.stringify([id,button.textContent,values]);
      if (conflict && pending !== request) {
        pending = request;
        status.textContent = '将'+conflict+'，请再次点击“'+button.textContent+'”确认。';
        return;
      }
      if (button === remove) {
        drafts.delete(id);
        show('已删除草案，当前输入未变。');
      } else if (button === save) {
        drafts.set(id,{schema,values});
        show('已保存「'+group.title+'」，切页后可手动恢复。未提交。');
      } else {
        fields.forEach((f,i) => { f.value = saved.values[i]; });
        for (const out of scope.querySelectorAll(output)) out.textContent = '';
        for (let node = fields[0]; node !== host; node = node.parentElement)
          if (node.tagName === 'DETAILS') node.open = true;
        show('已恢复手填内容，未提交、未核验。请重新核对。');
      }
    }

    const observer = new doc.defaultView.MutationObserver(records => {
      if (records.some(r => !bar.contains(r.target))) scan();
    });
    function cleanup() {
      observer.disconnect();
      host.removeEventListener('input',edit);
      host.removeEventListener('change',edit);
      save.onclick = restore.onclick = remove.onclick = picker.onchange = null;
      bar.remove();
      if (detach === cleanup) detach = null;
    }
    detach = cleanup;
    picker.onchange = () => show();
    save.onclick = restore.onclick = remove.onclick = act;
    host.addEventListener('input',edit);
    host.addEventListener('change',edit);
    observer.observe(host,{childList:true,subtree:true,attributes:true,attributeFilter:['hidden','disabled','readonly','inert']});
    scan();
    return cleanup;
  };
})();
