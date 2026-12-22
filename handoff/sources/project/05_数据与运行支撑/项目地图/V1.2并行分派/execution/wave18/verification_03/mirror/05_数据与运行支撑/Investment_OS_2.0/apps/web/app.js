const modules = [
 ['overview','总览','S00','M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z'],
 ['personal','个人投资','S01','M20 21v-2a7 7 0 0 0-14 0v2 M17 7a4 4 0 1 1-8 0 4 4 0 0 1 8 0'],
 ['research','投资研究','S02','M10 18a8 8 0 1 0 0-16 8 8 0 0 0 0 16z M16 16l6 6 M6 10h8 M10 6v8'],
 ['quant','量化实验','S03','M4 20h16 M9 3h6 M10 3v7L4 19 M14 3v7l6 9 M8 14h8'],
 ['portfolio','组合管理','S04','M3 21V11h5v10 M10 21V3h5v18 M17 21v-7h5v7'],
 ['risk','独立风控','S05','M12 2l8 4v6c0 5-8 10-8 10S4 17 4 12V6z M8 12l3 3 5-6'],
 ['execution','模拟交易','S06','M3 7h17l-4-4 M21 17H4l4 4 M20 7l-4 4 M4 17l4-4'],
 ['performance','绩效复盘','S07','M3 3v18h18 M6 16l5-5 4 3 6-9'],
 ['evolution','持续进化','S08','M20 8a8 8 0 0 0-14-3L3 8 M3 3v5h5 M4 16a8 8 0 0 0 14 3l3-3 M21 21v-5h-5'],
 ['infrastructure','数据与系统','S09','M3 5c0-4 18-4 18 0s-18 4-18 0z M3 5v7c0 4 18 4 18 0V5 M3 12v7c0 4 18 4 18 0v-7']
];
const $ = s => document.querySelector(s);
const escapeHTML = v => String(v).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
let savedTasks=[];
try { const stored=JSON.parse(localStorage.getItem('investment-os-research')||'[]'); if(Array.isArray(stored)) savedTasks=stored.filter(t=>t&&typeof t.title==='string'&&typeof t.path==='string'&&typeof t.question==='string'); } catch {}
const metrics = (items) => `<div class="metrics">${items.map(([label,value,unit,foot])=>`<div class="metric"><div class="metric-label">${label}<span>↗</span></div><div class="metric-value">${value}<small>${unit}</small></div><div class="metric-foot">${foot}</div></div>`).join('')}</div>`;
function heading(kicker,title,description,action=''){return `<section class="page-heading"><div><p class="eyebrow">${kicker}</p><h1>${title}</h1><p class="subtitle">${description}</p></div><div class="heading-actions">${action}</div></section>`;}
const notice = '<div class="notice"><span>◈</span><strong>前端演示空间</strong><span>尚未连接行情、模型或交易账户。</span><span>LOCAL PREVIEW</span></div>';
const taskButton='<button class="button primary" data-action="new-task"><span>＋</span> 新建研究任务</button>';
function taskRows(tasks){return tasks.map((t,i)=>`<tr><td><strong>${escapeHTML(t.title)}</strong><small>${escapeHTML(t.path)}</small></td><td><span class="pill ${t.kind||'gray'}">${escapeHTML(t.status||'本地草案')}</span></td><td><button class="text-link" data-task="${i}">查看详情 ↗</button></td></tr>`).join('');}
function overview(){return heading('YOUR INVESTMENT WORKSPACE','让每一次投资，都有据可循。','从一个想法出发，连接研究、验证、组合与复盘。', '<button class="button" data-action="export">↓ 导出概览</button>'+taskButton)+notice+
 metrics([['研究草案',String(savedTasks.length),'项','保存在当前浏览器']])+
 `<div class="grid-main"><section class="card"><div class="card-head"><h2>组合表现</h2></div><p class="empty">暂无绩效数据。</p></section><section class="card"><div class="card-head"><h2>资产配置</h2><a class="text-link" href="#portfolio">查看组合 ↗</a></div><p class="empty">暂无目标权重。</p></section></div>`+
 `<section class="card" style="margin-bottom:22px"><div class="card-head"><div><h2>从研究到决策</h2><p>每一步都有证据，每一关都可以选择不交易。</p></div><span class="pill gray">流程示意</span></div><div class="pipeline">${[['01','投资研究',String(savedTasks.length),'项草案'],['02','量化验证','—','待接入'],['03','组合构建','—','待接入'],['04','独立风控','—','待接入'],['05','模拟执行','—','待接入'],['06','绩效复盘','—','待接入']].map(([n,t,v,u])=>`<div class="stage"><span class="stage-id">STEP ${n}</span><h3>${t}</h3><small><strong>${v}</strong>${u}</small></div>`).join('')}</div></section>`+
 `<div class="grid-bottom"><section class="card"><div class="card-head"><h2>正在关注的研究</h2><a class="text-link" href="#research">全部研究 ↗</a></div><div class="table-wrap"><table><thead><tr><th>研究主题</th><th>当前阶段</th><th>操作</th></tr></thead><tbody>${taskRows(savedTasks.slice(0,3))||'<tr><td colspan="3" class="empty">暂无研究草案。</td></tr>'}</tbody></table></div></section><section class="card"><div class="card-head"><h2>下一步，从小闭环开始</h2><a class="text-link" href="#infrastructure">建设状态 ↗</a></div><div class="activity">${[['01','确定第一个市场','选择资产范围、研究问题和对照基准。'],['02','接入可追溯数据','核对授权、质量与信息可用时间。'],['03','运行一次完整模拟','先核对结果，再扩展模型与自动化。']].map(([n,t,p])=>`<div class="activity-item"><span class="activity-icon">${n}</span><div><h3>${t}</h3><p>${p}</p></div></div>`).join('')}</div></section></div>`;}
function research(){return heading('RESEARCH OS / S02','投资研究','把直觉变成问题，把问题变成可检验的假设。','<a class="button" href="/apps/web/opportunities">查看机会</a>'+taskButton)+notice+`<div class="toolbar"><input class="search" type="search" id="research-search" aria-label="搜索研究" placeholder="搜索研究主题或路径…"><span class="muted">草案保存在本机浏览器，不会自动调用 AI</span></div><section class="card"><div class="table-wrap"><table><thead><tr><th>研究主题与路径</th><th>当前阶段</th><th>操作</th></tr></thead><tbody id="research-rows">${taskRows(savedTasks)||'<tr><td colspan="3" class="empty">暂无研究草案。</td></tr>'}</tbody></table></div></section>`;}
function quant(){return heading('QUANT RESEARCH LAB / S03','量化实验室','先与简单方法比较，再判断复杂模型是否值得。','<button class="button" data-action="quant-info">实验接入说明 ↗</button>')+notice+`<section class="card" style="margin-top:22px"><div class="card-head"><h2>每个真实实验都需要回答</h2><span class="pill gray">尚未运行</span></div><div class="pipeline">${['数据当时可用？','有独立测试期？','是否计入成本？','是否优于基准？','结果能否复现？','何时会失效？'].map((t,i)=>`<div class="stage"><span class="stage-id">CHECK 0${i+1}</span><h3>${t}</h3><small>待真实实验核实</small></div>`).join('')}</div></section>`;}
function portfolio(){return heading('PORTFOLIO OS / S04','组合管理','查看组合目标、持仓及风险敞口。')+notice+`<section class="card"><div class="card-head"><h2>目标配置</h2></div><p class="empty">暂无目标权重，账户尚未接入。</p></section>`;}
function risk(){return heading('INDEPENDENT RISK / S05','独立风控','投资建议经过验证，订单仍然需要独立检查。')+notice+metrics([['风险政策','未确认','','限额必须由你决定'],['执行权限','未启用','','当前仅可浏览原型'],['账户快照','未接入','','无真实账户数据'],['自动放行','关闭','','界面按钮不产生交易权限']])+`<section class="card"><div class="card-head"><h2>订单检查清单</h2><span class="pill gray">设计要求 · 尚未实现规则引擎</span></div><div class="table-wrap"><table><thead><tr><th>检查项</th><th>检查目的</th><th>状态</th></tr></thead><tbody>${[['资金与持仓','不得超出实际可用资金'],['集中度与杠杆','遵守用户确认的投资政策'],['行情有效期','拒绝过期或异常价格'],['策略与订单版本','批准只适用于具体订单'],['重复提交与恢复','未知状态先查询和对账']].map(([t,p])=>`<tr><td><strong>${t}</strong></td><td>${p}</td><td><span class="pill gray">待接入</span></td></tr>`).join('')}</tbody></table></div></section>`;}
const genericContent={
 personal:['PERSONAL INVESTMENT OS / S01','个人投资','让系统理解你的投资方法，同时保留你的最终决定权。',[['投资政策','投资目标、期限、现金需求、资产范围和风险限制。','待你确认'],['个人策略','用自然语言记录规则，再转换为可以验证的定义。','待实现策略编辑器'],['观点与假设','区分硬限制、软偏好和需要检验的临时判断。','规划中'],['决策日记','记录证据、分歧、人工调整和不交易的原因。','规划中']]],
 execution:['EXECUTION OS / S06','模拟交易','先核对订单、成交、现金与持仓，再评估进一步接入。',[['订单生命周期','订单意图 → 风控批准 → 模拟提交 → 成交或拒绝。','模拟引擎待接入'],['资金与持仓账本','记录费用、现金变化、仓位及成交事件。','账本待实现'],['故障与恢复','订单状态不明时先查询；重启后先对账。','恢复机制待实现'],['真实交易','后续需要独立授权、券商接口与适用验收。','未启用']]],
 performance:['PERFORMANCE OS / S07','绩效复盘','把赚了多少与为什么赚钱，分开回答。',[['收益与基准','统一币种、费用、现金流和收益口径。','等待实验或账本'],['风险与回撤','查看波动、最大回撤、集中度和风险暴露。','等待真实计算'],['策略与交易归因','区分策略贡献、共同风险和执行成本。','规划中'],['研究逻辑复盘','跟踪投资假设兑现、失效和反面证据。','规划中']]],
 evolution:['EVOLUTION OS / S08','持续进化','发现新方法，保留旧证据，用真实任务决定是否升级。',[['模型与方法候选','登记新模型、论文和工具，保存出处与适用条件。','候选发现待接入'],['基准与挑战者','在同一数据、预算和成本下公平比较。','评估流程待接入'],['审核与更新','测试、审核、批准之后，才更新使用版本。','审批流程待实现'],['监控与回滚','记录升级影响、异常和可用替代方案。','规划中']]]
};
function generic(key){const [k,t,p,cards]=genericContent[key];return heading(k,t,p,key==='personal'?'<a class="button" href="/apps/web/user-config">资金与风险配置</a>':'')+notice+`<div class="module-grid">${cards.map(([title,desc,status],i)=>`<section class="card"><span class="eyebrow">0${i+1} / ${key.toUpperCase()}</span><h3>${title}</h3><p>${desc}</p><span class="pill gray">${status}</span></section>`).join('')}</div>`;}
function infrastructure(){return heading('SHARED INFRASTRUCTURE / S09','数据与系统','明确哪些已经可用，哪些仍然只是设计。','<a class="button" href="../../docs/source/02_Investment_OS_2.0_总体架构与Codex工程交接.md" target="_blank" rel="noopener">查看原始框架 ↗</a>')+notice+`<section class="card"><div class="card-head"><h2>建设状态</h2><span class="pill">V0.1 前端原型</span></div><div class="table-wrap"><table><thead><tr><th>能力</th><th>当前状态</th><th>下一步</th></tr></thead><tbody>${[['前端工作台','已实现','十大模块导航、研究草案'],['研究草案','已实现 · 本机保存','后续接入正式任务与数据库'],['原始架构文档','已归档','配套登记册与新 Benchmark 尚未提供'],['市场与数据','待确定','选市场，核对数据许可与可用时间'],['量化引擎','待接入','核查项目现有 Qlib / RD-Agent 环境'],['数据库与后台任务','待实现','数据契约、持久化、版本与恢复'],['模型服务','待接入','确认服务、权限与预算'],['风控与模拟交易','待实现','确定性规则、撮合与账本核对'],['双机与云端调度','待验证','统一工作负载与故障恢复测试']].map(([a,b,c])=>`<tr><td><strong>${a}</strong></td><td><span class="pill ${b.startsWith('已')?'':'gray'}">${b}</span></td><td>${c}</td></tr>`).join('')}</tbody></table></div></section>`;}
const sectionGuides = {
 overview: {
  purpose: '这是整个投资工作空间的入口，帮助你先看清研究进度、组合概况和待处理事项，再进入具体模块。',
  usage: '每次打开系统先看这里：有哪些想法正在研究、哪些结果需要确认、下一步该做什么。',
  result: '得到一张全局进度图，知道注意力应该放在哪里。',
  example: '发现一项研究需要补证据 → 进入投资研究；想看资产如何分配 → 进入组合管理。',
  current: '当前可查看研究草案并导出概览。组合绩效和资产数据待接入。'
 },
 personal: {
  purpose: '把你的投资目标、原则、偏好和买卖规则记录清楚，让后续研究与组合决策围绕你的要求展开。',
  usage: '当你想明确投资期限、可接受的风险，或把自己的选股与退出经验整理成规则时使用。',
  result: '形成经你确认的投资政策、个人策略和观点记录，作为其他模块的共同依据。',
  example: '记录“不使用杠杆”，将它设为组合与风控都必须遵守的限制；新投资想法先送去检验。',
  current: '当前展示功能结构；投资政策编辑、策略录入和版本管理尚未接入。'
 },
 research: {
  purpose: '研究宏观、行业、公司或事件，把“我觉得有机会”变成有来源、有反面证据、可以检验的投资假设。',
  usage: '当你想弄清一项资产为什么可能有机会、市场是否已经反映这个机会，以及判断何时会失效时使用。',
  result: '形成研究报告与明确假设，再决定进入量化验证、继续观察或停止研究。',
  example: '研究实际利率变化是否影响黄金，并检查美元、避险需求等其他解释。',
  current: '当前可新建、保存、搜索和查看本机研究草案；资料采集、AI 分析与自动证据核验尚未接入。'
 },
 quant: {
  purpose: '用数据检验投资规则是否站得住脚，区分有道理的想法与经过验证、扣除成本后仍可能有用的方法。',
  usage: '当你已经有明确的选股、买卖或调仓规则，想知道它是否优于简单持有，以及换个时期是否仍有效时使用。',
  result: '得到可复现的实验记录、历史检验与独立测试报告，决定保留、修改或放弃候选策略。',
  example: '比较每月再平衡与长期持有，在相同数据、费用和测试期下检查差异。',
  current: '当前展示实验验证要求。行情、模型和回测尚未接入。'
 },
 portfolio: {
  purpose: '把多个策略与个人观点放在一起，决定资金如何分配，并检查不同组合是否重复承担同一种风险。',
  usage: '当你需要确定各类资产的比例、比较目标配置与现有持仓，或判断是否值得调仓时使用。',
  result: '形成满足资金与风险约束的目标持仓及调整建议，交给独立风控检查。',
  example: '两个策略都看好同一资产时，先合并计算敞口，避免各自分配后导致仓位过高。',
  current: '当前等待接入持仓、目标权重及调仓计算。'
 },
 risk: {
  purpose: '在执行前独立检查拟议订单是否符合你批准的限制，并在数据或账户状态不明时阻止新增风险。',
  usage: '每次准备执行调整时检查资金、仓位、集中度、杠杆、价格有效性与重复订单等问题。',
  result: '对具体订单给出允许或拒绝及原因；订单变化或批准过期后需要重新检查。',
  example: '即使策略建议买入，只要超过已确认的仓位上限，风控就应拒绝该订单。',
  current: '当前展示检查清单；风险限额未确认，规则引擎和账户检查尚未实现。'
 },
 execution: {
  purpose: '把通过风控的订单走完提交、成交、撤单与对账流程，先在无真实资金的环境中检验整条业务链。',
  usage: '当策略和风控已经具备验证依据，需要观察订单如何影响现金与持仓，以及异常如何恢复时使用。',
  result: '留下订单状态、模拟成交、资金与持仓账本，并核对它们是否一致。',
  example: '模拟一笔只成交一部分的订单，检查剩余数量、费用、现金和持仓是否都记录正确。',
  current: '当前仅展示流程结构；尚无模拟撮合、订单服务或交易连接，不能通过此页下单。'
 },
 performance: {
  purpose: '复盘结果以及结果产生的原因，分清市场涨跌、选股方法、资产配置和交易成本各自的影响。',
  usage: '完成一次实验或一段模拟运行后，比较收益、风险、基准与原来的投资假设。',
  result: '形成绩效与归因报告，记录哪些判断得到支持、哪些失效、下一步应改进什么。',
  example: '组合上涨，但涨幅低于简单基准；继续检查是配置差异、策略信号还是交易成本造成的。',
  current: '当前展示复盘维度；尚无真实账本、绩效计算或归因结果。'
 },
 evolution: {
  purpose: '管理新模型、新研究方法和软件更新，让改进经过比较和审核，并保留版本与回退依据。',
  usage: '发现新工具、旧策略效果变化，或准备更新模型和依赖时，先在这里登记候选并安排验证。',
  result: '形成有测试证据的升级提案，决定批准、拒绝、继续测试或停用。',
  example: '新模型先用同一批任务与旧模型比较，通过独立审核后再决定是否替换。',
  current: '当前展示更新流程；自动发现、评估、审批和回滚服务尚未接入。'
 },
 infrastructure: {
  purpose: '管理系统依赖的数据、知识、任务和计算资源，同时明确各项能力的实际建设状态。',
  usage: '当你需要查数据来源、了解哪些功能可用、定位任务失败原因，或规划下一步接入时使用。',
  result: '提供可追溯的数据与运行记录，以及清楚的已完成、待实现和待验证清单。',
  example: '某次实验无法复现时，核对它使用的数据快照、策略版本和计算环境。',
  current: '当前可查看建设状态和原始框架；数据库、行情服务、模型服务与跨节点调度尚未接入。'
 }
};
function sectionGuide(key) {
 const guide = sectionGuides[key];
 return `<section class="section-guide" aria-label="本模块使用说明">
  <div class="guide-title"><span class="guide-symbol" aria-hidden="true">i</span><h2>这个模块用来做什么？</h2></div>
  <p class="guide-purpose">${guide.purpose}</p>
  <div class="guide-columns"><div><h3>什么时候用</h3><p>${guide.usage}</p></div><div><h3>会得到什么</h3><p>${guide.result}</p></div></div>
  <p class="guide-example"><strong>举个例子</strong>${guide.example}</p>
  <p class="guide-current"><strong>当前可用程度</strong>${guide.current}</p>
 </section>`;
}
function performance(){
 return heading('PERFORMANCE OS / S07','绩效复盘','查看已生成的模拟报告与原始账本。',
 '<a class="button" href="/apps/web/research-history">打开历史研究绩效</a>')+
 '<section class="card" aria-labelledby="simulation-history-title"><div class="card-head"><h2 id="simulation-history-title">模拟运行历史</h2></div><div id="simulation-history" aria-live="polite"><p class="empty">正在读取模拟运行。</p></div></section>';
}
async function loadSimulation(root){
 try {
  const response=await fetch('/api/simulation/latest',{cache:'no-store'});
  if(response.status===404){root.textContent='暂无已发布的模拟运行。';return;}
  if(!response.ok)throw new Error('History API unavailable');
  const run=await response.json();
  if(run.scope!=='synthetic_only')throw new Error('Unexpected history scope');
  const values=[['期末净值',run.nav+' '+run.currency],['单期净收益',run.net_return_pct+'%'],
    ['成交持仓',run.quantity],['现金',run.cash+' '+run.currency],['费用',run.fee+' '+run.currency],
    ['模拟标的',run.instrument_id],['配置版本',run.config_id],['估值时间',run.valuation_as_of]];
  root.innerHTML='<p class="muted">合成样例 · 已对账的模拟结果</p><dl>'+values
    .map(([key,value])=>'<dt>'+escapeHTML(key)+'</dt><dd>'+escapeHTML(value)+'</dd>').join('')+
    '</dl><details><summary>运行与账本编号</summary><p>'+escapeHTML(run.run_id)+'</p><p>'+escapeHTML(run.ledger_id)+'</p></details>';
 } catch {root.textContent='无法读回该次模拟运行。';}
}
function render(){const key=location.hash.slice(1)||'overview';const current=modules.find(m=>m[0]===key)||modules[0];$('#crumb').textContent=current[1];$('#navigation').innerHTML=modules.map(([id,title,code,path])=>`<a href="#${id}" aria-label="${title} ${code}" class="${id===current[0]?'active':''}" ${id===current[0]?'aria-current="page"':''}><svg viewBox="0 0 24 24" aria-hidden="true"><path d="${path}"/></svg><span>${title}</span><em>${code}</em></a>`).join('');const pages={overview,research,quant,portfolio,risk,performance,infrastructure};$('#content').innerHTML=pages[current[0]]?pages[current[0]]():generic(current[0]);$('#content .page-heading').insertAdjacentHTML('afterend', sectionGuide(current[0]));const history=$('#simulation-history');if(history)loadSimulation(history);window.scrollTo(0,0);}
let toastTimer;function toast(message){$('#toast').textContent=message;$('#toast').classList.add('show');clearTimeout(toastTimer);toastTimer=setTimeout(()=>$('#toast').classList.remove('show'),3200);}
function detail(title,body){$('#detail-content').innerHTML=`<h2>${escapeHTML(title)}</h2><p>${escapeHTML(body)}</p>`;$('#detail-dialog').showModal();}
function filterTasks(){
 const query=($('#research-search')?.value||'').toLowerCase();
 const matches=savedTasks.map((task,index)=>({task,index})).filter(({task})=>(task.title+task.path).toLowerCase().includes(query));
 $('#research-rows').innerHTML=matches.map(({task,index})=>taskRows([task]).replace('data-task="0"',`data-task="${index}"`)).join('')||'<tr><td colspan="3" class="empty">暂无匹配的研究草案。</td></tr>';
}
document.addEventListener('click',e=>{const el=e.target.closest('button');if(!el)return;
 if(el.dataset.action==='new-task')$('#task-dialog').showModal();
 if(el.dataset.task!==undefined){const t=savedTasks[Number(el.dataset.task)];if(t)detail(t.title,`${t.path} · 本地草案。${t.question}`);}
 if(el.dataset.action==='quant-info')detail('真实实验接入要求','需要先确定市场、历史股票池、数据可用时间、调仓规则、成本和基准。随后核查已有 Qlib 环境，运行可复现的基准实验。当前页面没有训练模型或运行回测。');
 if(el.dataset.action==='export'){const data={version:'0.1.0-preview',mode:'demo',exported_at:new Date().toISOString(),local_research_drafts:savedTasks,connected_accounts:0,disclaimer:'当前导出包含本地研究草案。行情与交易账户尚未接入。'};const url=URL.createObjectURL(new Blob([JSON.stringify(data,null,2)],{type:'application/json'}));const a=document.createElement('a');a.href=url;a.download='investment-os-preview.json';a.click();setTimeout(()=>URL.revokeObjectURL(url),1000);toast('已导出概览与本地研究草案');}
});
$('#task-form').addEventListener('submit',e=>{e.preventDefault();const data=new FormData(e.target);const task={title:data.get('title').trim(),path:data.get('path'),question:data.get('question').trim()};if(!task.title||!task.question){toast('请填写研究主题和研究问题');return;}const next=[task,...savedTasks];try{localStorage.setItem('investment-os-research',JSON.stringify(next));savedTasks=next;}catch{toast('浏览器无法保存草案，请检查本地存储空间或权限');return;}$('#task-dialog').close();e.target.reset();render();toast('研究草案已保存在当前浏览器');});
$('#content').addEventListener('input',e=>{if(e.target.id==='research-search')filterTasks();});
['close-dialog','cancel-dialog'].forEach(id=>$('#'+id).onclick=()=>$('#task-dialog').close());$('#close-detail').onclick=()=>$('#detail-dialog').close();$('#help').onclick=()=>detail('关于 Investment OS 2.0','这是运行在本机的前端原型，展示原架构的十大业务模块。可使用导航、研究草案保存、搜索和导出。行情、AI、量化计算、数据库、模拟交易、真实交易均尚未接入。');
window.addEventListener('hashchange',render);render();
