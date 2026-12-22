let active='overview', chart=null, chartMode=0;
function dashboard(){
  const b=boards[index], top=b.rows.slice(0,20);
  const notices=top.filter(hasNotice), risk=top.filter(r=>r.vol!==null);
  const flagged=notices[0] || top.find(r=>r.vol==null) || top[0];
  const actions=notices.length?notices:top.filter(r=>r.vol==null);
  const coverage=(100*b.ranked/b.rows.length).toFixed(1);
  const limits=boards.map((x,n)=>`<button class="limit" data-open="${n}"><span>${x.label}</span>
     <span class="bar"><i style="width:${100*x.ranked/x.rows.length}%"></i></span>
     <span>${fmt(x.ranked)} / ${fmt(x.rows.length)}</span></button>`).join('');
  el('overview').innerHTML=`<div class="bento">
    <section class="panel b-main">
      <div class="b-head"><div><p class="eyebrow">${b.title} · ${b.day}</p>
        <div class="big-num">${coverage}<small>%</small></div>
        <p class="muted">已评分 ${fmt(b.ranked)} 只　·　未评分 ${fmt(b.rows.length-b.ranked)} 只</p></div>
        <div class="row"><button class="btn small ${!chartMode?'on':''}" data-chart="0">前 20 指标</button>
        <button class="btn small ${chartMode?'on':''}" data-chart="1">全榜得分</button></div>
      </div>
      <div id="signalChart" class="chart tall" role="img" aria-label="${b.label}按名次展示，横轴为排名，非时间"></div>
      <div class="row"><span class="sub">横轴为名次，点击图中证券查看依据</span><a class="right" href="#quant/watch">展开完整榜单 →</a></div>
    </section>
    <div class="b-side">
      <section class="focus"><p class="eyebrow">优先核对 · ${notices.length?'目录与公告':'波动数据'}</p>
       <h2>${esc(flagged.code)} · 第 ${flagged.rank} 名</h2>
       <p>${esc(flagged.event || flagged.change || (flagged.status!=='N'?statuses[flagged.status]:flagged.risk))}</p>
       <button class="btn primary" data-stock="${esc(flagged.id)}">查看依据 →</button>
      </section>
      <section class="panel"><div class="panel-h"><h2>榜首观察</h2><a href="#quant/watch">前 20 →</a></div>
      <ul class="wl">${top.slice(0,5).map(r=>`<li><button data-stock="${esc(r.id)}">${esc(r.code)}</button>
        <div><div class="meta">${index===2?'等权得分':metrics[index]} ${index===2?score(r.score):metric(r)}</div>
        <div class="bar"><i style="width:${r.score}%"></i></div></div><span class="mono">${score(r.score)}</span></li>`).join('')}</ul></section>
    </div>
    <section class="panel b-risk"><div class="panel-h"><h2>全池覆盖</h2><span class="sub">已评分 / 候选</span></div>${limits}</section>
    <section class="panel b-alerts"><div class="panel-h"><h2>需要核对</h2><span class="badge warn">前 20 · ${20-risk.length} 席缺波动参考</span></div>
    ${actions.slice(0,3).map(r=>`<button class="alert" data-stock="${esc(r.id)}"><b>${esc(r.code)}</b><span>${esc(r.event||r.change||(r.status!=='N'?statuses[r.status]:r.risk))}</span> ↗</button>`).join('')}
    <a href="#data">核对来源与缺口 →</a></section></div>`;
  drawChart(b);
}
function drawChart(b){
  const node=el('signalChart');
  if(!node || !window.echarts)return;
  const rows=b.rows.slice(0,chartMode?b.ranked:20);
  const series=index===2&&!chartMode ? [['动量百分位','a'],['毛利百分位','b']] :
    chartMode ? [['得分','score']] : [[metrics[index]+' (%)',index===1?'gp':'move']];
  const axis={axisLabel:{color:'#9AA7B8',fontFamily:'monospace'},axisTick:{show:false},axisLine:{lineStyle:{color:'#384352'}}};
  chart=window.echarts.init(node,null,{renderer:'svg'});
  chart.setOption({
    color:['#6CF0CC','#F5B544'],animation:!matchMedia('(prefers-reduced-motion: reduce)').matches,
    legend:{top:0,left:0,textStyle:{color:'#C6D0DD'},icon:'roundRect',itemHeight:4},
    tooltip:{trigger:'axis',renderMode:'richText',backgroundColor:'#101a24',borderColor:'#47606a',textStyle:{color:'#eef2f7'},
      formatter:items=>{const r=rows[items[0].dataIndex];return r.code+'  #'+r.rank+'\n'+items.map(v=>v.seriesName+'  '+score(v.value)).join('\n');}},
    grid:{top:42,left:7,right:15,bottom:29,containLabel:true},
    xAxis:{...axis,type:'category',boundaryGap:false,data:rows.map(r=>r.rank),
      axisLabel:{...axis.axisLabel,hideOverlap:true,formatter:v=>'#'+v}},
    yAxis:{...axis,type:'value',scale:true,splitNumber:5,splitLine:{lineStyle:{color:'#27313D',type:'dashed'}}},
    series:series.map(([name,key],n)=>({name,type:'line',symbolSize:6,showSymbol:!chartMode,
      data:rows.map(r=>r[key]),lineStyle:{width:2.2,shadowColor:n?'#F5B54444':'#6CF0CC55',shadowBlur:10},
      areaStyle:{color:new window.echarts.graphic.LinearGradient(0,0,0,1,[
        {offset:0,color:n?'#F5B5442a':'#6CF0CC44'},{offset:1,color:'#0D111800'}])}}))
  });
  chart.on('click',p=>{if(rows[p.dataIndex])openStock(rows[p.dataIndex].id);});
}
function clearChart(){if(chart){chart.dispose();chart=null;}}
function openStock(id){
  chooseBoard(index,id);
  if(location.hash!=='#quant/watch')history.pushState(null,'','#quant/watch');
  navigate('quant/watch',true);
}
function setRail(open){
  el('rail').classList.toggle('open',open);
  el('menuBtn').setAttribute('aria-expanded',String(open));
}
function navigate(path,keep=false){
  const customer=path==='selection';
  el('selection').hidden=!customer;
  el('adminShell').hidden=customer;
  if(customer){
    clearChart();setRail(false);
    active='selection';
    el('business').replaceChildren();
    el('content').replaceChildren();
    el('guide').open=false;
    window.SelectionView(el('selection'),boards,esc);
    window.scrollTo(0,0);
    return;
  }
  el('selection').replaceChildren();
  const key=path==='admin'?'infrastructure':path.split('/')[0];
  const mod=modules.find(m=>m[0]===key)||modules[0];
  active=mod[0]; clearChart();setRail(false);
  const watch=path==='quant/watch', home=active==='overview';
  el('sessionLabel').textContent=preview?'仅研究 · 业务已锁定':'记录只读 · 逐次核验';
  const ready=boards.length>0, business=el('business'), formal=el('formal');
  const research=['opportunities','research','macro','data'].includes(active);
  el('overview').hidden=!home||!ready;
  el('child').hidden=!watch||!ready;
  el('boards').hidden=!ready||!(home||watch||research);
  el('info').disabled=!ready;
  el('crumb').textContent='投资工作空间  /  '+mod[2]+(watch?'  /  量化研究':'');
  el('pageTitle').textContent=home?'工作台总览':watch?'五榜观察':mod[1];
  el('trialLabel').hidden=!(ready&&(home||watch||research));
  el('navigation').innerHTML=modules.map(([k,name],n)=>
    `<a href="#${k}" ${k===active&&!watch?'aria-current="page"':''}><i>${String(n+1).padStart(2,'0')}</i><span>${k==='quant'?'量化研究':name}</span></a>`+
    (k==='quant'?`<a class="child-link" href="#quant/watch" ${watch?'aria-current="page"':''}>↳ <span>五榜观察</span></a>`:'')).join('');
  business.hidden=home||watch;
  business.replaceChildren();
  el('content').replaceChildren();
  formal.hidden=preview||watch;
  const params=new URLSearchParams(location.search);
  const page=active;
  const section=document.createElement('section');
  const renderSection=(records=[])=>{
    if(!section.isConnected)return;
    const draw=window.PortalSections?.[page];
    if(!draw){section.textContent='模块未加载，请检查服务后重试。';return;}
    draw(section,{boards:research?boards:[],index,esc,go:hash=>{location.hash=hash;},records});
  };
  if(home&&ready)dashboard();
  if(watch&&ready&&!keep)chooseBoard(index);
  if(!business.hidden){
    business.append(section);
    renderSection();
  }
  const extra={personal:'policy',research:'filings',data:'quality'}[page];
  if(extra&&window.PortalSections?.[extra]){
    const target=document.createElement('section');
    business.append(target);
    window.PortalSections[extra](target,{esc,index,boards:[],records:[],go:hash=>{location.hash=hash;}});
  }
  const review=window.PortalChecks?.[page];
  if(!business.hidden && typeof review==='function'){
    const lab=document.createElement('section');
    lab.className='manual-review';
    lab.tabIndex=-1;
    lab.setAttribute('aria-label',mod[1]+' · 手工核对');
    const jump=document.createElement('button');
    jump.type='button';
    jump.className='btn small';
    jump.textContent='手工核对与隔离样例 ↓';
    jump.onclick=()=>{
      const first=lab.firstElementChild;
      const group=first?.matches('details')?first:first?.firstElementChild;
      if(group?.matches('details'))group.open=true;
      lab.focus({preventScroll:true});
      lab.scrollIntoView({block:'start'});
    };
    business.prepend(jump);
    business.append(lab);
    review(lab,{esc});
  }
  window.PortalHelp(el('pageHelp'), watch?'quant/watch':page,ready);
  const guide=el('guide');
  guide.hidden=watch;guide.open=false;
  const body=document.createElement('section');
  guide.querySelector('section').replaceWith(body);
  guide.ontoggle=()=>{
    if(guide.open&&!body.dataset.visited){
      body.dataset.visited='1';
      window.PortalSections.guide(body,{page,esc,focus:path.split('/')[1]});
    }
  };
  if(!watch&&path.includes('/')){
    guide.open=true;guide.scrollIntoView({block:'start'});
  }
  if(!formal.hidden){
    disposeWorkspaceChart();
    formal.open=params.has('run_id')||params.has('workspace');
    if(['archive','paper'].includes(params.get('workspace')) && Object.hasOwn(workspacePages,page)
       && !['run_id','account_id','snapshot_sha256'].some(key=>params.has(key))){
      el('content').innerHTML=workspacePage(page);
      loadWorkspace(page,el('workspace-snapshot'));
    }else{
      const onRows=['portfolio','risk','execution','holdings','performance'].includes(page)?renderSection:undefined;
      renderRun(page,mod[1],mod[4],params,onRows);
    }
  }
  window.PortalDrafts?.(el('content'),page);
  if(!guide.open)window.scrollTo(0,0);
}

let preview=true, loading=false, online=false;
const currentPath=()=>{
  const hash=location.hash.slice(1);
  if(location.pathname==='/apps/web/admin'&&!hash)return 'admin';
  if(!hash)return !preview&&location.search?'overview':'selection';
  return hash==='admin'||modules.some(([id])=>hash===id||hash.startsWith(id+'/'))?hash:'selection';
};
async function readDesk(name){
  const result=await fetch('/api/portal/'+name,{cache:'no-store',signal:AbortSignal.timeout(18000)});
  if(!result.ok)throw Error(name);
  return result.json();
}
function disconnected(allowRecords=false){
  online=false;preview=!allowRecords;
  clearChart();
  setSnapshot({boards:[],sources:{},pin:''});
  matches=[];selected=null;index=0;
  el('query').value='';
  el('sources').close();
  for(const key of ['sourceBody','overview','boards','rows','detail','title','desc','day','total'])el(key).replaceChildren();
  el('unavailable').innerHTML='<div class="panel">研究资料暂不可用。请核对本机服务、T7 和来源版本。 <button class="btn small" id="retry">重新核对</button></div>';
  el('retry').onclick=()=>connect();
  navigate(currentPath());
}
async function connect(check=false){
  if(loading)return;
  loading=true;
  let allowRecords=false;
  try{
    const status=await readDesk('status');
    if(status.service!=='lanchuan-portal'||!status.external)throw Error('offline');
    if(status.preview&&!location.search&&currentPath()==='selection'){
      location.replace('/apps/web/selection');
      return;
    }
    allowRecords=status.preview===false;
    if(check&&online&&preview===status.preview)return;
    const packet=await readDesk('research');
    if(packet.boards.length!==5||packet.boards.some(b=>b.ranked<20))throw Error('invalid');
    preview=status.preview!==false;
    setSnapshot(packet);
    online=true;
    el('unavailable').replaceChildren();
    navigate(currentPath());
  }catch(error){
    if(online||!check||!allowRecords&& !preview)disconnected(allowRecords);
  }finally{loading=false;}
}
window.startPortal=()=>{
  document.title='澜川研究台 · Investment OS';
  document.querySelector('link[href="styles.css"]').disabled=true;
  for(const style of document.querySelectorAll('link[href^="research/"]'))document.head.append(style);
  document.body.replaceChildren(el('portal').content.cloneNode(true));
  if(location.pathname==='/apps/web/admin')document.querySelector('.rail-foot a').href='/apps/web/selection';
  bindWatch();
  el('boards').onclick=e=>{
    const item=e.target.closest('[data-board]');if(!item)return;
    e.preventDefault();chooseBoard(Number(item.dataset.board));
    navigate(currentPath(),true);
    el('boards').children[index].scrollIntoView({block:'nearest',inline:'nearest'});
  };
  el('main').addEventListener('click',e=>{
    const button=e.target.closest('#overview button, #business button[data-open]');if(!button)return;
    const {stock,open,chart:mode}=button.dataset;
    if(stock)openStock(stock);
    if(open!==undefined){chooseBoard(Number(open));location.hash='quant/watch';}
    if(mode!==undefined){chartMode=Number(mode);clearChart();dashboard();}
  });
  el('menuBtn').onclick=()=>setRail(!el('rail').classList.contains('open'));
  el('navigation').onclick=()=>setRail(false);
  el('dismiss').onclick=()=>setRail(false);
  document.addEventListener('keydown',e=>{if(e.key==='Escape')setRail(false);});
  window.addEventListener('resize',()=>chart?.resize());
  window.addEventListener('hashchange',()=>navigate(currentPath()));
  document.querySelector('.skip').onclick=e=>{e.preventDefault();el('main').focus();};
  window.addEventListener('focus',()=>connect(true));
  window.addEventListener('pageshow',e=>{if(e.persisted)connect();});
  setInterval(()=>{if(online&&!document.hidden)connect(true);},30000);
  el('fallback').hidden=true;
  if(currentPath()==='selection'){el('selection').hidden=false;el('selection').textContent='正在核对候选名单…';}
  el('unavailable').textContent='正在核对研究来源…';
  el('info').disabled=true;
  connect();
};
