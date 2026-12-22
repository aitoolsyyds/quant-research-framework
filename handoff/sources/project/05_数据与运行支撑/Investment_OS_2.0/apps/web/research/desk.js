'use strict';
const el = id => document.getElementById(id);
let boards=[], sources={}, pin='', byId=[];
const esc = value => String(value ?? '').replaceAll('&','&amp;').replaceAll('<','&lt;')
    .replaceAll('>','&gt;').replaceAll('"','&quot;').replaceAll("'",'&#39;');
const fmt = num => num.toLocaleString('en-US');
const score = n => n == null ? '—' : n.toFixed(2);
const pct = n => n == null ? '—' : score(n)+'%';
const statuses = {N:'目录状态正常',D:'未满足持续上市要求',E:'申报逾期',H:'持续上市及申报均有待核事项'};
const hasNotice = r => r.status !== 'N' || r.event || r.change;
const views = ['前 20','全池','未评分','有提示'];
const metrics = ['动量','毛利资产比','两项百分位','10 日涨跌','10 日涨跌'];
function setSnapshot(data){
  postReview=data.postReview??null;
  el('toolsIntro').replaceChildren();
  boards=data.boards; sources=data.sources; pin=data.pin;
  byId=boards.map(b=>new Map(b.rows.map(r=>[r.id,r])));
  if(boards.length)chooseBoard(0);
}
const pageSize = 20;
let index = 0, view = 0, page = 0, selected = null, matches = [];
const link = (key,label) => '<details class="trace"><summary>'+esc(label)+'</summary><code>'+esc(key)+' · SHA-256 '+esc(sources[key].sha)+'</code></details>';
const badge = r => hasNotice(r) ? '<span class="badge warn">'+esc(r.status)+(r.status==='N'?' · 事项':'')+'</span>' : '<span class="muted">N</span>';
function metric(r) {
  if (index===2) return score(r.a)+' / '+score(r.b);
  return pct(index===1 ? r.gp : r.move);
}

function chooseBoard(i,focus=null){
  index=i;
  view=focus ? 1 : 0;
  page=0;
  selected=focus;
  el('query').value='';
  const b=boards[i];
  el('boards').innerHTML=boards.map((board,j)=>{
    return `<a href="#quant/watch" data-board="${j}" class="${i===j?'now':''}" aria-pressed="${i===j}">
      <b>${j>2?'短线':'长线'} · ${board.label}</b>
      ${board.day.slice(5)}　${fmt(board.ranked)} / ${fmt(board.rows.length)}</a>`;
  }).join('');
  el('title').textContent=b.title;
  el('day').textContent=b.day;
  const riskCount=b.rows.slice(0,20).filter(r=>r.vol!=null).length;
  el('desc').textContent=b.desc+'　未评分 '+fmt(b.rows.length-b.ranked)+' 只。前 20 中 '+riskCount+' 只有波动参考。';
  el('metric').textContent=metrics[i];
  revisionPanel(b);
  refresh();
}

function refresh(){
  const q=el('query').value.trim().toUpperCase();
  const test=[r=>r.rank && r.rank<=20,()=>true,r=>r.rank==null,hasNotice][view];
  matches=boards[index].rows.filter(r=>test(r) && (!q || [r.code,r.name,r.id].some(v=>v.toUpperCase().includes(q))));
  if(q) matches.sort((a,b)=>Number(b.code===q)-Number(a.code===q));
  const pos=matches.findIndex(r=>r.id===selected);
  page=pos<0 ? 0 : Math.floor(pos/pageSize);
  el('views').innerHTML=views.map((v,i)=>`<button data-view="${i}" aria-pressed="${i===view}">${v}</button>`).join('');
  showPage(pos<0 ? null : selected);
}
function showPage(focus=null){
  const start=page*pageSize, rows=matches.slice(start,start+pageSize);
  el('rows').innerHTML=rows.map(r=>`<tr data-id="${esc(r.id)}"><td>${r.rank??'—'}</td>
    <td><button aria-label="查看 ${esc(r.code)}">${esc(r.code)}</button>
    <div class="company" title="${esc(r.name)}">${esc(r.name)}</div></td>
    <td><b>${score(r.score)}</b></td><td>${metric(r)}</td><td>${pct(r.vol)}</td><td>${badge(r)}</td></tr>`).join('');
  el('total').textContent=matches.length ? `${start+1}–${start+rows.length} / ${fmt(matches.length)} 只` : '0 只';
  el('prev').disabled=page===0;
  el('next').disabled=start+pageSize>=matches.length;
  el('empty').hidden=matches.length>0;
  el('scroll').scrollTop=0;
  stockDetail(focus ?? rows[0]?.id);
  if(focus) {
    const active=el('rows').querySelector('.selected');
    if(active) el('scroll').scrollTop=Math.max(0,active.getBoundingClientRect().top-el('scroll').getBoundingClientRect().top-50);
  }
}

function stockDetail(id){
  selected=id;
  const b=boards[index], r=byId[index].get(id);
  for(const tr of el('rows').children) {
    tr.classList.toggle('selected',tr.dataset.id===id);
    tr.querySelector('button').setAttribute('aria-pressed',String(tr.dataset.id===id));
  }
  if(!r){el('detail').textContent='暂无匹配，试试其他代码或名称。';return;}
  const jumps=boards.map((other,j)=>{
    if(j===index)return '';
    const hit=byId[j].get(id);
    return `<button data-jump="${j}" ${hit?'':'disabled'}>${other.label} · ${!hit?'不在池内':hit.rank?'第 '+hit.rank+' 名':'未评分'}</button>`;
  }).join('');
  el('detail').innerHTML=`
    <div class="row"><h2>${esc(r.code)}</h2><span class="badge">${r.rank?'第 '+r.rank+' 名':'未评分'}</span>
    <button id="return" class="right">返回列表</button></div>
    <div class="sub">${esc(r.name)}</div>
    <div class="numbers">
      <div><small>榜内得分</small><b>${score(r.score)}</b></div>
      ${index===2 ? `<div><small>动量</small><b>${pct(r.move)}</b></div><div><small>毛利资产比</small><b>${pct(r.gp)}</b></div>` :
      `<div><small>${metrics[index]}</small><b>${metric(r)}</b></div><div><small>波动参考</small><b>${pct(r.vol)}</b></div>`}
    </div>
    <div class="block"><h3>${r.rank==null?'未评分原因':r.rank<=20?'入榜依据':'评分说明'}</h3>
    <p>${esc(r.reason)}</p>
    ${index===2 ? `<p class="sub">动量百分位 ${score(r.a)} · 毛利百分位 ${score(r.b)}</p>`:''}</div>
    <div class="block"><h3>风险与公告</h3>
    <p>NATR14　<b>${r.vol==null?'缺数据':pct(r.vol)}</b>　<small>${esc(r.riskDay)}</small></p>
    <p class="sub">${esc(r.risk)}。仅供波动参考。</p>
    <p>${badge(r)}　${esc(statuses[r.status] || '待核实')}</p>
    ${r.event?'<p class="warn">'+esc(r.event)+'</p>':''}
    ${r.change?'<p class="warn">信号日前变动 · '+esc(r.change)+'</p>':''}
    ${r.evidence?'<p class="sub">'+esc(r.category)+' · '+esc(r.evidence)+'</p>':''}</div>
    <div class="block"><h3>同一证券在其他榜单</h3><div class="jump">${jumps}</div></div>
    <details class="block"><summary>查看来源与时间</summary>
    <p>${esc(r.id)} · ${esc(b.note)}</p><p>信号日 ${b.day}<br>截止 ${esc(b.cutoff)}<br>目录 ${esc(r.directory)}</p>
    ${r.filing?'<p>申报号 '+esc(r.filing)+'<br>收件 '+esc(r.received)+'</p>':''}
    <p>${link(b.file,'原始全榜')}　${link('逐席核对.csv','逐席核对')}　${link('原件索引.csv','原件索引')}</p>
    <small>公告为事后核查，未改动当期排名。原始文件按永久 ID 查找。</small></details>`;
}

function sourceView(){
  const b=boards[index];
  return `<div class="block"><h3>${b.title} · ${b.day}</h3><p>${esc(b.note)}。截止时间 ${esc(b.cutoff)}。</p>
  <p>${b.desc}共 ${fmt(b.rows.length)} 只，${fmt(b.ranked)} 只已评分。空值显示为横线，不按零计算。</p></div>
  <div class="block"><h3>如何阅读</h3><p>前 20 按源文件名次展示。搜索默认查本榜全池。跨榜以永久 ID 匹配，长短线信号日不同。</p>
  <p>波动参考使用 14 日归一化真实波幅（NATR14），不参与打分。目录 N 为正常，D 为上市要求未达标，E 为申报逾期，H 为两项并存。「有提示」包含目录异常、变动或公告。</p>
  <p>本页为固定快照。尚未核齐停复牌、交易场所与许可。公告仅供事后核查，不表示当时已知。</p></div>
  <div class="block"><h3>本地原件</h3>${Object.keys(sources).map(key=>{
    const board=boards.find(item=>item.file===key);
    return '<p class="row">'+link(key,board?board.title+' · 全榜':key)+'<code class="right">'+sources[key].sha.slice(0,12)+'</code></p>';
  }).join('')}<small>SHA-256 前 12 位 · 复核清单 ${pin.slice(0,12)}</small></div>`;
}
function showSources(){
  el('sourceBody').innerHTML=sourceView();
  el('sources').showModal();
}
function bindWatch(){
el('views').onclick=e=>{
  if(!e.target.matches('button'))return;
  view=Number(e.target.dataset.view);
  if(!view)el('query').value='';
  selected=null;refresh();el('views').children[view].focus({preventScroll:true});
};
el('query').oninput=()=>{view=el('query').value.trim()?1:0;selected=null;refresh();};
el('prev').onclick=()=>{page--;showPage();};
el('next').onclick=()=>{page++;showPage();};
el('reset').onclick=()=>chooseBoard(index);
el('rows').onclick=e=>{
  const tr=e.target.closest('tr');
  if(tr){stockDetail(tr.dataset.id);if(matchMedia('(max-width:1160px)').matches)el('detail').scrollIntoView();}
};
el('detail').onclick=e=>{
  if(e.target.matches('[data-jump]')){chooseBoard(Number(e.target.dataset.jump),selected);el('boards').children[index].scrollIntoView({block:'nearest',inline:'nearest'});}
  if(e.target.id==='return')el('title').scrollIntoView();
};
el('info').onclick=showSources;
el('close').onclick=()=>el('sources').close();
}

// A comparison never replaces the selected board, the original detail, or the opportunity pool.
let postReview = null;
function revisionPanel(board) {
  const node = el('toolsIntro');
  node.replaceChildren();
  if (index !== 1 && index !== 2) return;
  const table = postReview?.tables?.[board.file];
  if (!table) {
    node.innerHTML='<p role="status">事后复核暂不可核实，以下仍为信号日原榜。</p>';
    return;
  }
  const original = byId[index];
  const rows = table.rows.map(after=>({after, before:original.get(after.id)}));
  const top = r=>r.rank != null && r.rank <= 20;
  const added = rows.filter(x=>top(x.after)&&!top(x.before));
  const lost = rows.filter(x=>top(x.before)&&!top(x.after));
  const change = added.length || lost.length
    ? [...added,...lost].map(({before,after})=>esc(before.code)+' '+(before.rank??'未评分')+' → '+(after.rank??'未评分')).join('　')
    : '前 20 成员不变';
  node.innerHTML=`<details class="panel revision"><summary>事后复核 · ${esc(table.name)}　已评分 ${fmt(board.ranked)} → ${fmt(table.ranked)}　${change}</summary>
    <p>核对年报起止日和原报金额后重排。新证据为事后补取，不能回填到 ${esc(board.day)}。下方主表和个股研究仍用原榜。</p>
    <div class="row"><label class="field">复核范围<select aria-label="复核范围">
      <option value="moved">前 20 进出</option><option value="new">新增评分</option>
      <option value="top">复核前 20</option><option value="all">全池对照</option>
    </select></label><label class="field">查两版记录<input type="search" autocomplete="off" placeholder="代码、名称或永久 ID"></label></div>
    <div class="scroll"><table><thead><tr><th>代码</th><th>原名次</th><th>复核名次</th><th>原分</th><th>复核分</th><th>原因及原件</th></tr></thead><tbody></tbody></table></div>
    <div class="row"><span role="status"></span><button type="button" class="btn small right">上页对照</button><button class="btn small" type="button">下页对照</button></div>
    <details><summary>核对来源</summary><p>原榜 ${esc(sources[board.file].sha)}</p><p>复核榜 ${esc(table.sha)}</p><p>逐项复验 ${esc(postReview.pin)}</p></details></details>`;
  const scope = node.querySelector('select');
  const input = node.querySelector('input');
  const [prev,next] = node.querySelectorAll('button');
  let offset=0;
  scope.value=added.length||lost.length?'moved':'new';
  const range={
    moved:x=>top(x.before)!==top(x.after),
    new:x=>x.before.rank==null&&x.after.rank!=null,
    top:x=>top(x.after), all:()=>true
  };
  function show(){
    const q=input.value.trim().toUpperCase();
    const matched=rows.filter(x=>range[scope.value](x)&&(!q||
      [x.before.code,x.before.id,x.before.name].some(v=>v.toUpperCase().includes(q))));
    const batch=matched.slice(offset,offset+pageSize);
    node.querySelector('tbody').innerHTML=batch.map(({before,after})=>
      `<tr><td><b>${esc(before.code)}</b></td><td>${before.rank??'未评分'}</td><td>${after.rank??'未评分'}</td>
       <td>${score(before.score)}</td><td>${score(after.score)}</td><td><details><summary>${esc(after.reason)}</summary>
       <p>${esc(before.id)} · ${esc(before.name)}</p><p>原榜　${esc(before.reason)}</p>
       <p>申报号　${esc(after.filing||'缺失')}</p><p>风险核对　${esc(after.risk||'待核')}</p></details></td></tr>`).join('');
    node.querySelector('[role=status]').textContent=matched.length ?
      `${offset+1}–${offset+batch.length} / ${fmt(matched.length)} 只 · C 级事后对照` : '当前范围无匹配记录。';
    prev.disabled=offset===0;
    next.disabled=offset+pageSize>=matched.length;
    node.querySelector('.scroll').scrollTop=0;
  }
  scope.onchange=()=>{offset=0;show();};
  input.oninput=()=>{if(input.value.trim())scope.value='all';offset=0;show();};
  prev.onclick=()=>{offset=Math.max(0,offset-pageSize);show();};
  next.onclick=()=>{if(!next.disabled){offset+=pageSize;show();}};
  show();
}
