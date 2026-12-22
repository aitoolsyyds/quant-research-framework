const modules = [
 ["overview", "总览", "S00", "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z", "查看同一次运行的资金、持仓和成交。"],
 ["personal", "投资配置", "S01", "M20 21v-2a7 7 0 0 0-14 0v2 M17 7a4 4 0 1 1-8 0 4 4 0 0 1 8 0", "核对运行当时的预算、风险限制和生效日期。"],
 ["opportunities", "投资机会", "S02", "M12 3v18 M3 12h18 M5 5h14v14H5z", "查看机会来源、价格条件与判断。"],
 ["research", "个股研究", "S02", "M10 18a8 8 0 1 0 0-16 8 8 0 0 0 0 16z M16 16l6 6 M6 10h8 M10 6v8", "核对估值、反面证据和判断失效条件。"],
 ["macro", "宏观与行业", "S02", "M3 19h18 M5 17V9 M12 17V5 M19 17V3", "查看事件及其对行业的影响。"],
 ["factors", "因子中心", "S03", "M3 5h18 M3 12h18 M3 19h18 M7 3v4 M15 10v4 M10 17v4", "核对定义、覆盖范围及缺失原因。"],
 ["quant", "策略实验", "S03", "M4 20h16 M9 3h6 M10 3v7L4 19 M14 3v7l6 9 M8 14h8", "对照样本、参数、基线和实验结果。"],
 ["portfolio", "选股与组合", "S04", "M3 21V11h5v10 M10 21V3h5v18 M17 21v-7h5v7", "从评分追到组合目标和资金约束。"],
 ["risk", "风险中心", "S05", "M12 2l8 4v6c0 5-8 10-8 10S4 17 4 12V6z M8 12l3 3 5-6", "核对风险限制、触发值和处置意见。"],
 ["execution", "模拟交易", "S06", "M3 7h17l-4-4 M21 17H4l4 4 M20 7l-4 4 M4 17l4-4", "只读查看已有委托、成交与费用。"],
 ["holdings", "资金与持仓", "S06", "M3 5h18v14H3z M15 9h6v6h-6z", "核对同一账本下的现金、冻结金额和持仓。"],
 ["performance", "绩效复盘", "S07", "M3 3v18h18 M6 16l5-5 4 3 6-9", "查看收益、费用、回撤和对照基准。"],
 ["evolution", "策略改进", "S08", "M20 8a8 8 0 0 0-14-3L3 8 M3 3v5h5 M4 16a8 8 0 0 0 14 3l3-3 M21 21v-5h-5", "追踪假设、验证结果和采用记录。"],
 ["data", "数据中心", "S09", "M3 5c0-4 18-4 18 0s-18 4-18 0z M3 5v7c0 4 18 4 18 0V5 M3 12v7c0 4 18 4 18 0v-7", "查看来源、获准用途和仍缺的证据。"],
 ["infrastructure", "系统与任务", "S09", "M3 4h18v6H3z M3 14h18v6H3z M7 7h2 M7 17h2", "查看任务、依赖、异常和同步状态。"]
];
const $ = s => document.querySelector(s);
const escapeHTML = v => String(v).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let savedTasks=[];
if(typeof window==="undefined" || !window.startPortal)try { const stored=JSON.parse(localStorage.getItem('investment-os-research')||'[]'); if(Array.isArray(stored)) savedTasks=stored.filter(t=>t&&typeof t.title==='string'&&typeof t.path==='string'&&typeof t.question==='string'); } catch {}
function heading(kicker,title,description,action=''){return `<section class="page-heading"><div><p class="eyebrow">${kicker}</p><h1>${title}</h1><p class="subtitle">${description}</p></div><div class="heading-actions">${action}</div></section>`;}
const toolsLink = (section, label) => `<a class="button" href="/apps/web/research-tools?section=${section}">${label}</a>`;
const taskButton='<button class="button primary" data-action="new-task"><span>＋</span> 新建研究任务</button>';
function taskRows(tasks){return tasks.map((t,i)=>`<tr><td><strong>${escapeHTML(t.title)}</strong><small>${escapeHTML(t.path)}</small></td><td><span class="pill ${['gray','green','gold'].includes(t.kind) ? t.kind : 'gray'}">${escapeHTML(t.status||'本地草案')}</span></td><td><button class="text-link" data-task="${i}">查看详情 ↗</button></td></tr>`).join('');}
function render() {
  disposeWorkspaceChart();
  const current = modules.find(m => m[0] === location.hash.slice(1)) || modules[0];
  const [page, title, , , description] = current;
  $('#crumb').textContent = title;
  $('#navigation').innerHTML = modules.map(([id, name, code, icon]) =>
    `<a href="#${id}" aria-label="${name} ${code}" ${id === page ? 'class="active" aria-current="page"' : ''}>
      <svg viewBox="0 0 24 24" aria-hidden="true"><path d="${icon}"/></svg><span>${name}</span><em>${code}</em></a>`).join('');
  const params = new URLSearchParams(location.search);
  const historical = ['archive','paper'].includes(params.get('workspace')) && Object.hasOwn(workspacePages, page)
    && !params.has('run_id') && !params.has('account_id') && !params.has('snapshot_sha256');
  $('.demo-badge').lastChild.textContent = historical ? ' 已存记录' : ' 只读审阅';
  if (historical) {
    $('#content').innerHTML = workspacePage(page);
    loadWorkspace(page, $('#workspace-snapshot'));
  } else {
    renderRun(page, title, description, params);
    if (page === 'research') {
      $('#content').insertAdjacentHTML('beforeend',
        '<details class="card run-sheet"><summary>本机草案 · 单独保存</summary>'
        + '<p>这些草案只保存在当前浏览器，未纳入任何运行。</p>'
        + '<div class="run-select">' + taskButton + '<button class="button" data-action="export">导出草案</button>'
        + '<label>查找草案<input type="search" id="research-search"></label></div>'
        + '<div class="table-wrap"><table><tbody id="research-rows"></tbody></table></div></details>');
      filterTasks();
    }
  }
  window.scrollTo(0,0);
}
let toastTimer;function toast(message){$('#toast').textContent=message;$('#toast').classList.add('show');clearTimeout(toastTimer);toastTimer=setTimeout(()=>$('#toast').classList.remove('show'),3200);}
function detail(title,body){$('#detail-content').innerHTML=`<h2>${escapeHTML(title)}</h2><p>${escapeHTML(body)}</p>`;$('#detail-dialog').showModal();}
function filterTasks(){
 const query=($('#research-search')?.value||'').toLowerCase();
 const matches=savedTasks.map((task,index)=>({task,index})).filter(({task})=>(task.title+task.path).toLowerCase().includes(query));
 $('#research-rows').innerHTML=matches.map(({task,index})=>taskRows([task]).replace('data-task="0"',`data-task="${index}"`)).join('')||'<tr><td colspan="3" class="empty">暂无匹配的研究草案。</td></tr>';
}
if (window.startPortal) { window.startPortal(modules); } else {
document.addEventListener('click',e=>{const el=e.target.closest('button');if(!el)return;
 if(el.dataset.action==='new-task')$('#task-dialog').showModal();
 if(el.dataset.task!==undefined){const t=savedTasks[Number(el.dataset.task)];if(t)detail(t.title,`${t.path} · 本地草案。${t.question}`);}
 if(el.dataset.action==='export'){const data={version:'0.1.0-preview',mode:'demo',exported_at:new Date().toISOString(),local_research_drafts:savedTasks,connected_accounts:0,disclaimer:'当前导出包含本地研究草案。行情与交易账户尚未接入。'};const url=URL.createObjectURL(new Blob([JSON.stringify(data,null,2)],{type:'application/json'}));const a=document.createElement('a');a.href=url;a.download='investment-os-preview.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);toast('已导出概览与本地研究草案');}
});
$('#task-form').addEventListener('submit',e=>{e.preventDefault();const data=new FormData(e.target);const task={title:data.get('title').trim(),path:data.get('path'),question:data.get('question').trim()};if(!task.title||!task.question){toast('请填写研究主题和研究问题');return;}const next=[task,...savedTasks];try{localStorage.setItem('investment-os-research',JSON.stringify(next));savedTasks=next;}catch{toast('浏览器无法保存草案，请检查本地存储空间或权限');return;}$('#task-dialog').close();e.target.reset();render();toast('研究草案已保存在当前浏览器');});
$('#content').addEventListener('input',e=>{if(e.target.id==='research-search')filterTasks();});
['close-dialog','cancel-dialog'].forEach(id=>$('#'+id).onclick=()=>$('#task-dialog').close());$('#close-detail').onclick=()=>$('#detail-dialog').close();$('#help').onclick=()=>detail('查阅一次运行','输入运行编号与账户。切换板块后仍使用同一份已核对的记录。更正会单独标出。页面不会启动计算、交易或调度。');
$('footer > span:last-child').textContent = '数据来源与运行范围在各页面标示';
window.addEventListener('hashchange',render);render();
}
