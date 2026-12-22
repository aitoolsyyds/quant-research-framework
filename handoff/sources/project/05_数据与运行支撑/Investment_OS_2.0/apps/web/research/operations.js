;(()=>{
  'use strict';
  const sections=window.PortalSections??={};
  const uses={MOM12_1:'12–1 月动量',GP_AT:'毛利资产比',ROC10:'10 日涨跌',NATR14:'波动参考',RETURN_LABELS:'收益标签'};
  const phase={passed:'通过',partial:'部分',recheck:'待复验',unverified:'未验',paused:'暂停',blocked:'受阻',
    missing:'缺失',unknown:'待核对',pending:'待处理',running:'进行中',failed:'失败',completed:'已结束',
    applicable:'范围匹配',verified:'已核对',within_budget:'预算内',quota_exhausted:'额度已用尽',
    missing_verifier:'缺独立来源或来源未通过核验',missing_or_invalid_binding:'缺少有效任务绑定',
    incomplete_or_mismatched:'批次不一致或收发未齐',decision_unverified:'尚未核对授权',
    outside_window:'不在有效期内',revision_mismatch:'版本不符',revoked:'已撤销',
    healthy:'正常',needs_check:'需检查',waiting:'等待',stale:'陈旧',interrupted:'已中断',
    waiting_condition:'等待条件',queued:'排队中',succeeded:'成功',binding_mismatch:'绑定不符',
    needs_reconciliation:'先核对上次结果',ready:'就绪',not_required:'无需恢复'};
  const control={'D00-07':['授权','核对原始确认、适用任务、有效期及撤销记录'],
    'D00-05':['预算','核对额度、实际用量、余额和对应任务'],
    'D00-10':['模块交接','逐一核对同一版本的发送、接收、签收及实际消费记录']};
  function project(target,name,render){
    target.textContent='正在核对来源…';
    return readDesk(name).then(data=>{
      if(data.status==='unavailable')throw Error();
      if(target.isConnected)render(data);
    }).catch(()=>{
      if(!target.isConnected)return;
      target.innerHTML='<p role="alert">来源暂不可核实。请检查外盘及对应凭证。 <button class="btn small">重新读取</button></p>';
      target.querySelector('button').onclick=()=>project(target,name,render);
    });
  }
  sections.data=(root,{boards,esc})=>{
    root.innerHTML='<section class="panel" data-use></section><section class="panel"><div class="panel-h"><h2>研究覆盖 · 07T</h2><span class="badge warn">仅试排</span></div>'+
      (boards.length?boards.map((b,i)=>`<button class="limit" data-open="${i}"><span>${esc(b.label)}</span><span>${b.day} · 缺 ${b.rows.length-b.ranked} 只</span><span>${b.ranked} / ${b.rows.length} →</span></button>`).join('')+
        '<details><summary>查看本榜来源、版本与核对口径</summary>'+sourceView()+'</details>':'<p>当前无法核实试排快照。</p>')+'</section>';
    project(root.querySelector('[data-use]'),'release',d=>{
      root.querySelector('[data-use]').innerHTML=`<div class="panel-h"><h2>正式用途 · ${d.eligible.length} / 5</h2><span class="muted">${esc(d.version||'尚未发布')}</span></div>
        <p>正式用途需逐项核对版本、许可、覆盖与时点。试排和历史诊断不计入。</p>`+
        Object.entries(uses).map(([k,label])=>`<p class="row"><b>${label}</b><span class="right">${d.eligible.includes(k)?'待独立联验':'未放行'}</span></p>`).join('')+
        '<a href="#infrastructure">查看受影响的功能和任务 →</a>';
    });
  };
  function origin(a,esc){
    const state={missing_host_digest:'尚缺主机独立摘要',invalid:'原件清单无效或已过期',verified:'已核对',
      missing:'缺原件',not_checked:'未核对',unavailable:'暂不可读',mismatch:'原件与记录不符',
      inactive:'已失效',partial:'部分覆盖'};
    const channels={decisions:'授权',billing:'预算与用量',handoffs:'五方收发'};
    return '<details class="feature"><summary>原件核对 · '+esc(state[a?.manifest]||'待核实')+'</summary><p>'+
      Object.entries(channels).map(([key,title])=>title+'　'+esc(state[a?.channels?.[key]]||'未核对')).join('　·　')+
      '</p><p class="muted">核对签发方提供的来源和原始记录。即使原件一致，也要另查任务范围、余额和接收结果。这里不授予权限。</p></details>';
  }
  function reviewInfo(d,esc){
    const a=d.review||{};
    const status={absent:'尚未收到独立验收清单',invalid:'独立验收清单失效，未计入',
      verified:'本批原件已核对',partial:'有 '+(a.rejected||0)+' 项凭证待复核'};
    return '<p class="row"><b>'+esc(status[a.status]||'等待主机核验')+'</b>'+
      (a.as_of?'<small>'+esc(a.as_of)+' · 有效至 '+esc(a.expires_at)+'</small>':'')+
      '<button class="btn small" type="button" data-refresh>重新核对验收</button></p>';
  }
  function reviewRow(r,esc){
    const reasons={release:'数据用途或版本尚未核实',control:'缺少匹配的总控原件',upstream:'上游交接尚未核实',
      ui:'界面凭证不符',formal:'正式授权、依赖或审阅原件未通过',invalid:'原件缺失或接收链不符'};
    const line=(label,pin)=>pin?'<p>'+label+'　<code>'+esc(pin)+'</code></p>':'';
    return (r.review_issue?'<p class="warn">'+esc(reasons[r.review_issue]||'待核对')+'</p>':'')+
      line('联验收件摘要',r.review_ref)+line('正式验收摘要',r.formal_ref);
  }
  function tasks(root,d,esc){
    const jobs=d.jobs||{};
    const status=k=>esc(Object.hasOwn(phase,k)?phase[k]:(k||'待核对'));
    const channels=d.checks['D00-10'];
    const table=Object.entries(channels.parties).map(([label,row])=>`<tr><td>${esc(label)}</td>
      ${['sent','received','rejected','recorded_accepted','consumed','invalid'].map(k=>`<td>${esc(row[k]??'—')}</td>`).join('')}
      <td>${row.verified?'已核对':'待核对'}</td></tr>`).join('');
    root.innerHTML=`<div class="panel-h"><h2>任务 · ${d.task_count} 条</h2><span class="muted">${esc(d.as_of)}</span></div>
      <p>依赖 ${d.dependencies} 项　受影响 ${d.affected_tasks} 条　待核对结果 ${d.pending_actions} 条　未关闭问题 ${d.issues.open}</p>
      <div class="checks">${Object.entries(control).map(([id,[label,hint]])=>{
        const r=d.checks[id];
        return `<article><b>${label}</b> <span class="badge warn">${esc(phase[r.status]||r.status)}</span><p>${hint}</p>${r.reason?`<p class="muted">${status(r.reason)}</p>`:""}
          <small>${id} · 影响 ${r.affected_tasks} 条 · ${r.parties?'同批交接 '+r.same_snapshot+' / '+r.required:'已验证 '+r.verified_tasks+' 条'}</small></article>`;
      }).join('')}</div>
      ${origin(d.audit,esc)}
      <details class="feature"><summary>逐方核对交接 · 同一版本 ${channels.same_snapshot} / ${channels.required}</summary>
        <p>分别核查每一方的回执。不同版本的签收数不能相加作为同批交接。</p>
        <div class="table-wrap"><table><thead><tr><th>接收方</th><th>发送</th><th>接收</th><th>拒绝</th><th>登记签收</th><th>实际消费</th><th>异常</th><th>来源</th></tr></thead><tbody>${table}</tbody></table></div>
        <p>授权事件 ${d.checks['D00-07'].events} 条　预算资源 ${d.checks['D00-05'].resources} 项　问题事件 ${d.issues.events} 条　失败复验 ${d.issues.failed_retests} 条</p></details>
      <p>作业库另计 ${jobs.total??'待核'} 条，缺少输入绑定 ${jobs.missing??'待核'} 条，结果未明 ${jobs.unknown_outcomes??'待核'} 条。先核对原作业与产物，禁止重复派发。</p>
      <div class="row"><input type="search" aria-label="查任务" placeholder="功能编号或任务摘要"><select aria-label="按依赖筛选"><option value="">全部任务</option>${Object.entries(control).map(([k,[v]])=>`<option value="${k}">受${v}影响</option>`).join('')}</select>
      <select aria-label="核对状态" data-examine><option value="">全部状态</option><option value="pending">先查上次结果</option>
      <option value="checkpoint">已有断点</option><option value="unverified">授权待核</option><option value="billing">预算待核</option>
      <option value="multiple">多项依赖交叠</option><option value="unknown">健康状态待查</option></select>
      <button disabled class="btn">恢复已锁定</button><button disabled class="btn">取消已锁定</button></div>
      <p role="status" data-count></p><div class="table-wrap"><table><thead><tr><th>任务</th><th>状态</th><th>依赖数</th><th>断点</th><th>恢复</th><th>影响来源</th></tr></thead><tbody data-tasks></tbody></table></div>`;
    const q=root.querySelector('input'),f=root.querySelector('select'),view=root.querySelector('[data-examine]');
    const include={pending:r=>r.recovery==='needs_reconciliation',checkpoint:r=>r.checkpoint,
      unverified:r=>r.decision!=='applicable',billing:r=>r.budget!=='within_budget',
      multiple:r=>r.affected_by.length>1,unknown:r=>['unknown','needs_check','stale'].includes(r.health)};
    function draw(){
      const rows=d.tasks.filter(r=>(!view.value||include[view.value](r))&&(r.feature+' '+r.id).toLowerCase().includes(q.value.trim().toLowerCase())&&(!f.value||r.affected_by.includes(f.value)));
      root.querySelector('[data-count]').textContent=`当前 ${rows.length} / ${d.tasks.length} 条 · 展开任务可核对来源状态与更新时间`;
      root.querySelector('[data-tasks]').innerHTML=rows.map(r=>`<tr><td><details><summary>${esc(r.feature)}</summary><p>任务摘要 ${esc(r.id)}<br>更新时间 ${esc(r.updated_at)}</p>
        <p>健康 ${status(r.health)}　授权 ${status(r.decision)}　预算 ${status(r.budget)}</p>
        <p>${r.recovery==='needs_reconciliation'?'先查原动作和执行回执，结果不明时不重发。':r.prior_recovery?'存在历史恢复记录，请比对本次断点。':'未发现待核对的在途动作。'}</p></details></td>
        <td>${esc(phase[r.status]||r.status)}</td><td>${r.dependencies}</td><td>${r.checkpoint?'已记录':'无'}</td>
        <td>${esc(phase[r.recovery]||r.recovery)}</td><td>${esc(r.affected_by.map(k=>control[k]?.[0]||k).join('、')||'—')}</td></tr>`).join('')||'<tr><td colspan="6">没有匹配的任务。</td></tr>';
    }
    q.oninput=f.onchange=view.onchange=draw;draw();
  }
  function replayMarkup(r,esc){
    if(!r.observations?.length)return '';
    return `<section class="trace-panel" aria-label="隔离记录">
      <div class="panel-h"><h3>隔离记录 · ${esc(r.id)}</h3><span class="badge warn">虚构输入</span></div>
      <p class="muted">核对各模块实际返回的样例。只读，不会运行任务或更改账户。</p>
      <div class="row"><label>查找步骤 <input type="search" placeholder="输入关键词或记录编号"></label>
      <button class="btn small" type="button" data-clear>全部步骤</button>
      <span role="status" data-hit></span></div><ol>${r.observations.map((step,i)=>`
        <li><b>${String(i+1).padStart(2,'0')}　${esc(step.label)}</b><div>${esc(step.value)}</div>
        <details><summary>核对来源</summary><code>${esc(step.proof)}</code></details></li>`).join('')}</ol>
      <details><summary>查看核验时间和版本</summary><p>${esc(r.recheck_receipt.completed)}</p>
      <code>${esc(r.recheck_receipt.sha256)}</code></details></section>`;
  }
  function bindTrace(root){
    const pane=root.querySelector('.trace-panel');
    if(!pane)return;
    const input=pane.querySelector('input'), steps=Array.from(pane.querySelectorAll('li'));
    const filter=()=>{
      const q=input.value.trim().toLowerCase();
      let count=0;
      for(const step of steps){
        step.hidden=!step.textContent.toLowerCase().includes(q);
        if(!step.hidden)count++;
      }
      pane.querySelector('[data-hit]').textContent=count?`显示 ${count} / ${steps.length} 步`:'没有匹配的步骤';
    };
    input.oninput=filter;
    pane.querySelector('[data-clear]').onclick=()=>{input.value='';filter();input.focus();};
    filter();
  }
  function delivery(root,d,esc){
    const fields=Object.keys(d.dimensions);
    root.innerHTML=`<div class="panel-h"><h2>功能交付 · ${d.total} 项</h2><span class="muted">按功能去重</span></div>
      <div class="checks">${fields.map(k=>`<article>${esc(d.dimensions[k])}<p><b>${d.counts[k]} / ${d.total}</b>　${d.percent[k]}%</p></article>`).join('')}</div>
      <p>独立验收统计规定案例。界面只计已完成操作核验的功能，其余为待验。真实联验和正式验收另计。</p>
      ${reviewInfo(d,esc)}
      <details class="feature"><summary>按功能查隔离记录 · ${d.items.filter(r=>r.observations).length} 项</summary>
        <p>这里仅列出可追溯到隔离运行的记录。选择功能查看步骤和来源。</p>
        <div class="row">${d.items.filter(r=>r.observations).map(r=>`<a class="btn small" href="#${esc(r.page)}/${esc(r.id)}">${esc(r.id+' · '+r.name)}</a>`).join('')||'暂无可核对的版本。'}</div>
      </details>
      <p class="warn">${esc(d.issues.join(' · '))}</p>
      <div class="row"><input type="search" aria-label="查功能" placeholder="名称、编号或缺口"><select aria-label="按页面"><option value="">全部页面</option>${Object.entries(d.pages).map(([k,v])=>`<option value="${k}">${esc(v.title)} · ${v.total}</option>`).join('')}</select>
      <select aria-label="待验环节"><option value="">全部环节</option>${fields.map(k=>`<option value="${k}">${esc(d.dimensions[k])}未通过</option>`).join('')}</select></div>
      <p role="status"></p><div data-items></div>`;
    root.querySelector('[data-refresh]').onclick=()=>project(root,'delivery',next=>delivery(root,next,esc));
    const q=root.querySelector('input'),[page,step]=root.querySelectorAll('select');
    function draw(){
      const rows=d.items.filter(r=>(!page.value||r.page===page.value)&&(!step.value||r.states[step.value]!=='passed')&&
        [r.name,r.id,r.module,...r.gaps,r.next_step].join(' ').toLowerCase().includes(q.value.trim().toLowerCase()));
      root.querySelector('[role=status]').textContent=rows.length+' 项匹配';
      root.querySelector('[data-items]').innerHTML=rows.map(r=>`<details class="feature"><summary>${esc(r.id)}　${esc(r.name)} <small>${esc(r.business_status)}</small></summary>
        <p>${fields.map(k=>esc(d.dimensions[k])+' · '+esc(phase[r.states[k]]||r.states[k])).join('　')}</p>
        ${reviewRow(r,esc)}<p>输入　${esc(r.input)}　交给　${esc(r.handoff)}</p>
        <p>工程依赖　${esc(r.engineering_deps.join('、')||'无')}　业务缺口　${esc(r.gaps.join('、')||'查看验收条件')}</p>
        <p>下一步　${esc(r.next_step)}　${esc(r.formal_condition)}</p><p>验收　${esc(r.criterion)}</p>
        <a href="#${esc(r.page)}/${esc(r.id)}">打开${esc(d.pages[r.page].title)} →</a></details>`).join('');
    }
    q.oninput=page.onchange=step.onchange=draw;draw();
  }
  sections.infrastructure=(root,{esc})=>{
    root.innerHTML=`<div class="ops-links row" aria-label="核对入口">
      <button class="btn small" data-jump="control">任务与原件</button>
      <button class="btn small" data-jump="jobs">研究作业</button>
      <button class="btn small" data-jump="precheck">授权与预算预检</button>
      <button class="btn small" data-jump="transfer">五方交接</button>
      <button class="btn small" data-jump="delivery">148 项进度</button></div>
      <details class="panel" data-history><summary>五种选股方法的历史表现 · 2015–2020 开发期</summary><div></div></details>
      <section class="panel" data-control></section>
      <details class="panel" data-jobs><summary>研究作业 · 查输入与未明结果</summary><div></div></details>
      <section data-precheck></section><section class="panel" data-transfer></section>
      <section class="panel" data-delivery></section>`;
    const area=k=>root.querySelector('[data-'+k+']');
    root.querySelectorAll('[data-jump]').forEach(b=>b.onclick=()=>{
      const panel=area(b.dataset.jump);
      const box=panel.matches('details')?panel:(['transfer','precheck'].includes(b.dataset.jump)?panel.querySelector(':scope > details'):null);
      if(box)box.open=true;
      panel.tabIndex=-1;
      panel.focus({preventScroll:true});
      panel.scrollIntoView({block:'start'});
    });
    const history=area('history');
    history.ontoggle=()=>{
      const target=history.querySelector('div');
      if(!history.open){target.replaceChildren();return;}
      project(target,'diagnostic',d=>{
        if(!history.open)return;
        target.innerHTML=`<p>看前 20 名与同一股票池等权平均相比，已知价格变化贡献相差多少。长线看 1 个月，短线看 1 个交易日。</p>
          <p class="badge warn">仅供研究 · 五种方法均未证实有效</p>
          <div style="overflow:auto"><table><thead><tr><th>方法</th><th>前 20 已知席位</th><th>两侧完整期数</th><th>平均贡献差（百分点）</th></tr></thead><tbody>
          ${d.rows.map((r,i)=>`<tr><td>${i<3?'长线':'短线'} · ${esc(r.name)}</td><td>${r.known} / ${r.seats}</td><td>${r.pairs} / ${r.periods}</td><td>${r.diff_pp.toFixed(3)}</td></tr>`).join('')}
          </tbody></table></div>
          <p>前 20 名按只数选取。缺价仍保留原分母。两侧完整期很少，正值也不能证明能跑赢。未计费用和分红，未验证实际成交。</p>
          <small>V4.0 · 行业分类复核后 · ${esc(d.revision)} · 本机预览</small>`;
      });
    };
    project(area('control'),'control',d=>{
      tasks(area('control'),d,esc);
      window.PortalTransfer(area('transfer'),{esc},d);
    });
    window.PortalTransfer(area('transfer'),{esc},null);
    window.PortalJobReview(area('jobs').querySelector('div'),{esc});
    window.PortalPrecheck(area('precheck'),{esc});
    project(area('delivery'),'delivery',d=>delivery(area('delivery'),d,esc));
  };
  sections.guide=(root,{page,esc,focus})=>project(root,'delivery',d=>{
    const items=d.items.filter(r=>r.page===page);
    root.innerHTML=`<label>按功能查看 <select aria-label="选择功能">${items.map(r=>`<option value="${esc(r.id)}">${esc(r.id+' · '+r.name+(r.observations?' · 有隔离记录':''))}</option>`).join('')}</select></label><div data-case></div>`;
    const picker=root.querySelector('select');
    if(items.some(r=>r.id===focus))picker.value=focus;
    const link=id=>{
      const dep=d.items.find(r=>r.id===id);
      return dep?`<a href="#${esc(dep.page)}/${esc(dep.id)}">${esc(id+' '+dep.name)}</a>`:esc(id);
    };
    const draw=()=>{
      const r=items.find(x=>x.id===picker.value);
      if(!r)return;
      root.querySelector('[data-case]').innerHTML=`
        <h3>${esc(r.name)} · 怎么核对</h3>
        <p>先看本项要求，再对照输入和下游记录。缺少真实记录时，保留待核状态。</p><p>核对标准　${esc(r.criterion)}</p>
        ${reviewRow(r,esc)}${replayMarkup(r,esc)}
        <h3>${esc(r.case)}</h3><p>输入　${esc(r.input)}</p><p>下游　${esc(r.handoff)}</p>
        <p>工程依赖　${r.engineering_deps.map(link).join('　')||'无'}</p><p>正式依赖　${(r.formal_dependencies||[]).map(link).join('　')||esc(r.formal_condition)}</p>
        <p>当前　${esc(r.business_status)} · ${esc(r.formal_condition)}</p>
        <div class="checks">${r.testDesign.map((c,i)=>`<article><b>${['正常','异常','验收'][i]}</b><p>${esc(c.expected)}</p><small>${esc(c.name)}</small></article>`).join('')}</div>
        <p>规定案例 · ${esc(phase[r.states.independent])}　下一步 · ${esc(r.next_step)}</p>
        <p>核对清单仅在当前选择中保留，不提交审阅结果。</p>
        ${r.testDesign.map((c,i)=>`<label><input type="checkbox"> ${['正常流程','异常处理','验收条件'][i]}已查阅</label>`).join('')}`;
      bindTrace(root);
    };
    picker.onchange=draw;draw();
  });
})();
