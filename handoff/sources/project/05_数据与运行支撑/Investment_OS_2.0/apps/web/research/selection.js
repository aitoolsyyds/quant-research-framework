;(() => {
  'use strict';
  const methods = [
    ['月末动量','将最近一个月留出，比较此前的价格涨幅，观察强势能否延续。','过去涨幅'],
    ['盈利能力','用年报毛利与总资产的比值衡量企业使用资产创造毛利的能力。','毛利占总资产'],
    ['两项等权','只比较两项都有资料的公司，价格趋势和盈利能力各占一半。','两项综合分'],
    ['短线追涨','按过去 10 个交易日的涨幅从高到低排列，观察涨势能否延续。','近 10 日涨跌'],
    ['短线反转','先看过去 10 个交易日跌幅较大的股票，观察之后是否出现反弹。','近 10 日涨跌']
  ];
  let method=0, chosen=null;
  const percent=v=>Number.isFinite(v)?v.toFixed(2)+'%':'暂无';
  const priceGap=r=>/合并|沿革|拆股|连续性|快照接缝/.test(r.risk);
  const explain=r=>[
    /合并|沿革/.test(r.risk)?'曾用代码或公司合并记录待核实。':'',
    /拆股|快照接缝/.test(r.risk)?'拆股调整或价格衔接待核实。':'',
    /连续性/.test(r.risk)?'转入前后的行情能否连续比较仍待核实。':'',
    /缺起算日/.test(r.risk)?'缺少起始日价格，无法确认波动幅度。':'',
    r.risk&&!/合并|沿革|拆股|快照接缝|连续性|缺起算日|仅快照诊断/.test(r.risk)?r.risk:''
  ].filter(Boolean);
  const riskText=r=>r.status!=='N'?'上市或申报提示':
    r.event||r.change?'有公告或变动':priceGap(r)?'行情待核实':!Number.isFinite(r.vol)?'波动资料不全':'波动 '+percent(r.vol);
  function render(root,boards,esc){
    const b=boards[method];
    if(!b){
      root.onclick=null;
      root.innerHTML='<h1>选股观察</h1><p>暂时无法核对名单来源。请稍后刷新，当前没有可展示的名单。</p>';
      return;
    }
    const [name,how,metric]=methods[method];
    const rows=b.rows.filter(r=>Number.isInteger(r.rank)&&r.rank>=1&&r.rank<=20).sort((a,b)=>a.rank-b.rank);
    const value=r=>method!==1&&priceGap(r)?'待核实':method===2?Number.isFinite(r.score)?r.score.toFixed(1)+' 分':'暂无':percent(method===1?r.gp:r.move);
    const term=method<3?'1 个月':'1 个交易日';
    const tip='本榜观察期为 '+term+'，用于比较信号后的表现，不代表建议持有期限。';
    const first=rows.find(r=>r.rank===chosen)||rows[0];
    root.innerHTML=`<header class="sl-head"><strong>澜川<span> / 选股观察</span></strong><span>研究预览 · 仅供本人</span></header>
      <div class="sl-heading"><div><p class="eyebrow">NASDAQ　/　普通股</p><h1>哪些股票值得进一步研究？</h1></div>
      <div><span>信号日期</span> <time>${esc(b.day)}</time><small>历史快照 · 非实时行情</small></div></div>
      <nav aria-label="选择观察方法">${['长线','短线'].map((title,line)=>`<div><b>${title}</b>${methods.map(([n],i)=>(i>=3)===!!line?`<button type="button" data-method="${i}" aria-pressed="${method===i}">${n}</button>`:'').join('')}</div>`).join('')}</nav>
      <div class="sl-context"><div><b>${name}</b>　${how}</div>
      <div>观察期 <b>${term}</b>　已评分 <b>${esc(b.ranked)} / ${esc(b.total??b.rows.length)}</b> 只</div></div>
      <p class="sl-note">前 20 名按原始快照排列。点股票查看入选理由和风险。排名只比较已评分的股票，不能当作上涨概率。历史效果尚未验证。</p>
      <div class="sl-body">
        <section class="panel sl-list"><div class="sl-line"><span>排名</span><span>候选股票</span><span>${metric}</span><span>风险提示</span></div>
        ${rows.map((r,i)=>`<button class="sl-line" type="button" data-pick="${i}" aria-pressed="${r===first}"><span>${String(r.rank).padStart(2,'0')}</span><span><b>${esc(r.code)}</b><small>${esc(r.name)}</small></span><span>${value(r)}</span><span>${riskText(r)}</span></button>`).join('') || '<p>暂无可核对的候选。</p>'}</section>
        <div class="sl-side"><article class="panel" tabindex="-1" aria-live="polite"></article>
        <details class="panel"><summary>这套方法过去表现如何？</summary><p>历史对照中，名单和比较对象都有完整价格记录的时期很少。现有结果还不能证明这套方法能持续跑赢同类股票。</p><p>${tip}</p></details></div>
      </div>`;
    const detail=root.querySelector('article');
    function show(r){
      if(!r){detail.hidden=true;return;}
      chosen=r.rank;
      const risk=[...explain(r),r.status==='N'?'':({D:'未满足持续上市要求',E:'申报逾期',H:'持续上市及申报均有待核事项'})[r.status]||'上市状态待核',r.event,r.change].filter(Boolean);
      detail.innerHTML=`<div class="sl-rank">第 ${r.rank} 名 · ${name}</div><h2>${esc(r.code)}</h2><small>${esc(r.name)}</small>
        <h3>为什么入选</h3><p>${esc(r.reason)}</p>
        <div class="sl-measure">${metric}<b>${value(r)}</b></div>
        ${method===2?'<p>趋势和盈利能力按各自在同组中的位置打分，满分 100 分。</p>':''}
        <h3>要留意什么</h3><p>近期波动参考　${priceGap(r)?'待核实':percent(r.vol)}${r.riskDay?' · '+esc(r.riskDay):''}</p>
        ${risk.map(x=>'<p class="sl-alert">'+esc(x)+'</p>').join('')}
        <p>波动数据缺失不代表风险低。公告可能在信号日后才披露。</p>
        <button type="button" data-back>返回候选列表 ↑</button>`;
    }
    show(first);
    root.onclick=e=>{
      const button=e.target.closest('button');
      if(!button)return;
      const data=button.dataset;
      if(data.method!==undefined){
        method=Number(data.method);chosen=null;render(root,boards,esc);
        root.querySelector('[data-method][aria-pressed=true]').focus({preventScroll:true});
      }else if(data.pick!==undefined){
        show(rows[Number(data.pick)]);
        for(const item of root.querySelectorAll('[data-pick]'))item.setAttribute('aria-pressed',String(item===button));
        if(matchMedia('(max-width:900px)').matches)detail.focus();
      }else if(data.back!==undefined)root.querySelector('[data-pick][aria-pressed=true]').focus();
    };
  }
  window.SelectionView=render;
})();

