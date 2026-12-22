;(()=>{
  'use strict';
  const root=document.getElementById('selection');
  const esc=value=>String(value).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
  let active=0;
  async function refresh(){
    const request=++active;
    try{
      const response=await fetch('/api/portal/selection',{cache:'no-store',signal:AbortSignal.timeout(18000)});
      if(!response.ok)throw Error();
      const {boards}=await response.json();
      if(request!==active)return;
      if(boards.length!==5||boards.some(b=>b.rows.length!==20))throw Error();
      window.SelectionView(root,boards,esc);
    }catch{
      if(request!==active)return;
      window.SelectionView(root,[],esc);
      const retry=document.createElement('button');
      retry.textContent='重新读取';
      retry.onclick=()=>{retry.disabled=true;refresh();};
      root.append(retry);
    }
  }
  window.addEventListener('pageshow',e=>{if(e.persisted)refresh();});
  window.addEventListener('pagehide',()=>{active++;root.onclick=null;root.replaceChildren();});
  window.addEventListener('focus',()=>{if(!document.hidden)refresh();});
  refresh();
})();
