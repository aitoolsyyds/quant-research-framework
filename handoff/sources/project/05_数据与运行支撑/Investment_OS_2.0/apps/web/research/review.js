// Hand-entered records stay inside the mounted section. No service, jobs or storage.
;(() => {
  'use strict';
  const checks = window.PortalChecks ??= {};
  function requireValue(ok, message) { if (!ok) throw new Error(message); }
  function number(text, min = 0, max = 1000000000) {
    requireValue(/^-?\d{1,10}(?:\.\d{1,6})?$/.test(text) && +text >= min && +text <= max, '请核对数值范围与精度。');
    return +text;
  }
  function day(text) {
    requireValue(/^\d{4}-\d\d-\d\d$/.test(text) && Number.isFinite(Date.parse(text)) &&
      new Date(text).toISOString().slice(0,10) === text, '请填写有效日期。');
    return text;
  }
  function lines(text, width) {
    const rows = text.split('\n').filter(s => s.trim()).map(s => s.split('|').map(c=>c.trim()));
    requireValue(rows.length && rows.length<=100 && rows.every(r=>r.length===width && r.every(Boolean)),
      '每行请按说明用 | 分隔各列，不留空，最多 100 行。');
    return rows;
  }
  const choice = (key,label,...options) => [key,label,options];
  function panel(root, {esc}, spec) {
    const {title,note,fields,examples,review} = spec;
    const history = [], state = new Map();
    root.innerHTML = '<details class="panel"><summary>'+title+'</summary><p class="muted">'+note+
      ' · 仅限本页手工核对。切换页面即清空，不提交、不执行。</p><div class="row">'+
      examples.map(([text],i)=>'<button type="button" class="btn small" data-example="'+i+'">'+text+'</button>').join('')+
      '</div><div class="grid2">'+ fields.map(([key,label,kind])=>{
        const attr=' data-entry="'+key+'" autocomplete="off"';
        const control=Array.isArray(kind)?'<select'+attr+'><option value="">请选择</option>'+
          kind.map(t=>'<option>'+t+'</option>').join('')+'</select>':kind==='rows'?
          '<textarea rows="4" maxlength="6000"'+attr+'></textarea>':
          '<input type="'+(kind||'text')+'" maxlength="200"'+attr+'>';
        return '<label class="field">'+label+control+'</label>';
      }).join('')+'</div><div class="row"><button type="button" class="btn primary" data-check>核对并留存本页结果</button>'+
      '<button type="button" class="btn small" data-reset>清空本组演练</button></div>'+
      '<p role="status"></p><div data-history></div></details>';
    const get = sel => root.querySelector(sel);
    const field = key => get('[data-entry="'+key+'"]');
    const status = get('[role=status]');
    function load(values) {
      for(const [key] of fields) field(key).value=values[key]??'';
      status.textContent='示例已填入，可修改后核对。';
    }
    for(const [key] of fields) field(key).oninput=()=>{status.textContent='输入已变，请重新核对。';};
    examples.forEach(([,values],i)=>{get('[data-example="'+i+'"]').onclick=()=>load(values);});
    get('[data-reset]').onclick=()=>{history.length=0;state.clear();load({});get('[data-history]').replaceChildren();status.textContent='本组已清空。';};
    get('[data-check]').onclick=()=>{
      const values=Object.fromEntries(fields.map(([key])=>[key,field(key).value.trim()]));
      try {
        const result=review(values,state);
        const record=JSON.stringify([values,result]);
        const index=history.indexOf(record);
        if(index>=0){status.textContent='与第 '+(index+1)+' 次核对一致。'+result;return;}
        history.push(record);
        status.textContent='第 '+history.length+' 次 · '+result;
        const block=document.createElement('details');
        block.className='block';
        block.innerHTML='<summary>记录 '+history.length+' · '+esc(result.slice(0,50))+'</summary><p>'+esc(result)+'</p>'+
          fields.map(([key,label])=>'<p class="muted">'+esc(label)+'　'+esc(values[key]||'未填')+'</p>').join('');
        get('[data-history]').prepend(block);
      } catch(error) {status.textContent='未留存 · '+error.message;}
    };
  }
  const event = {subject:'材料行业',series:'原料指数',v:'初报 A',region:'本地',period:'2025-04',quote:'100',now:'105',
    at:'2025-05-02',until:'2025-05-03',cycle:'月度',related:'制造业成本',other:'102',otherPeriod:'2025-04',otherRegion:'本地',
    effect:'采购成本上升，需核实库存与套期保值',source:'样例表 2 行 4',expires:'2025-06-01'};
  const context = {
    title:'市场环境与产业链传导',note:'比较同口径前后值。每次保留版本、截止日和假设；相关资产只列同期观察。',
    fields:[['subject','研究范围'],['series','宏观指标名称'],['region','地域'],['period','观察期间'],choice('cycle','采样频率','日度','月度','季度'),
      ['quote','指标前值'],['now','指标本值'],['v','公告版本'],['source','指标原件位置'],['at','指标可用日','date'],['until','环境截止日','date'],
      ['related','相关资产或指标'],['other','相关观察值'],['otherRegion','相关地域'],['otherPeriod','相关期间'],
      ['effect','传导假设及待查项'],['expires','行业判断复核日','date']],
    examples:[['原料上涨',event],['截止后修订',{...event,v:'修订 B',now:'98',at:'2025-05-06'}],['跨期样例',{...event,otherPeriod:'2025-03'}]],
    review(v) {
      requireValue(Object.values(v).every(Boolean),'补齐来源、时间、范围与传导假设。');
      requireValue(day(v.expires)>=day(v.until),'复核日期早于截止日。');
      if(day(v.at)>v.until)return v.v+' 晚于截止，仅作事后记录。既有时点不变。';
      const diff=number(v.now,-1e9)-number(v.quote,-1e9);
      const effect=diff>0?'原料上涨时生产者或受益、采购者或承压':diff<0?'原料下跌时生产者或承压、采购者或受益':'未见变化';
      const related=v.otherPeriod===v.period&&v.region===v.otherRegion?
        v.related+' 同期值 '+number(v.other,-1e9)+'，单期不足以判断相关性':'期间或地域不同，分开报告';
      return v.subject+' · '+v.v+' · '+v.series+' 变化 '+Number(diff.toFixed(6))+'。'+effect+'，需验证传导。'+related+'。不推断因果或买卖方向。';
    }
  };
  const plan={asset:'SAMPLE-1',currency:'USD',preview:'10000',budget:'12000',short:'2025-05-01',long:'2026-03-31',asof:'2025-05-02',
    ref:'P1',base:'8000',cap:'15',stop:'10',rule:'短期触发失效后单独复核',benchmark:'手填基准 A'};
  const policy={
    title:'同一标的的期限与资金版本',note:'手工抄录政策截面与试算草案。实际规划金额须另与账户核实，不能在此生效。',
    fields:[['asset','对照证券编号'],['ref','手录政策编号'],['base','手录原政策金额'],['currency','规划币种代码'],['preview','隔离试算金额'],
      ['budget','拟调整的规划金额'],['asof','政策核对日','date'],['short','短期机会期限','date'],['long','长期机会期限','date'],
      ['benchmark','对照基准'],['cap','草案单标上限（%）'],['stop','草案回撤上限（%）'],['rule','重新评估条件']],
    examples:[['两条期限',plan],['调整规划资金',{...plan,budget:'15000'}],['缺少硬限制',{...plan,stop:''}]],
    review(v,state){
      requireValue(v.asset&&v.ref&&v.rule&&v.benchmark&&/^[A-Z]{3}$/.test(v.currency),'请核对标的、币种、政策编号、基准与复核条件。');
      const asof=day(v.asof),s=day(v.short),l=day(v.long);
      requireValue(s<l,'短期和长期到期顺序冲突。');
      const original=number(v.base),draft=number(v.budget),trial=number(v.preview);
      requireValue(Math.min(original,draft,trial)>0,'金额须为正数。');
      const policyKey=JSON.stringify([v.asset,v.ref]),bound=JSON.stringify([v.currency,original]);
      requireValue(!state.has(policyKey)||state.get(policyKey)===bound,'同编号原政策金额或币种冲突，请核对原件。');
      const gaps = [v.cap,v.stop].filter(x=>x==='').length;
      for(const x of [v.cap,v.stop])if(x)number(x,0,100);
      state.set(policyKey,bound);
      return v.asset+' · 短期'+(s<=asof?'重评':'未到期')+'，长期'+(l<=asof?'重评':'未到期')+'。'+v.currency+' 试算 '+trial+'，规划草案 '+draft+'，原政策 '+v.ref+' 仍为 '+original+
        '。'+(gaps?'缺硬限额，不可形成风控配置。':'手工限额已填，未授权。');
    }
  };

  const dossier={id:'QA-1',topic:'最近利润变强',period:'2025 年度',thesis:'经营利润改善',counter:'是否含一次性项目',evidence:'财报',
    claim:'披露',proof:'年报 V1 第12页 表3',ref:'DOC-01',quote:'经营利润 120 万元',revision:'初版',cut:'2026-03-25',start:'2026-03-23',
    available:'2026-03-23',event:'业绩披露',request:'H-01',test:'同口径逐季复核利润率',horizon:'下一季',action:'登记证据'};
  const casebook={
    title:'研究收件、引用与验证反馈',note:'按标的、报告期和假设编号留存。声明只是一条线索；撤回引用不会删除原始记录。',
    fields:[['id','标的永久编号（待定位可留空）'],['topic','原始问题'],['period','报告所属期间'],['request','研究假设编号'],
      ['thesis','待核论点'],['counter','反面依据或待查问题'],choice('claim','论点类型','披露','推测'),['evidence','所需资料'],
      ['ref','引用编号'],['proof','来源版本及页表'],['quote','关键事实与单位'],['revision','研究版本'],['start','事件发生日','date'],
      ['available','原件可见日','date'],['cut','判断截止日','date'],['event','同期事项'],['test','验证计划'],['horizon','验证期限'],
      choice('action','本次复核动作','登记证据','留存验证请求','记录未支持结论','记录无法判断','撤回引用')],
    examples:[['待定位问题',{...dossier,id:''}],['披露原件',dossier],['同期事件',{...dossier,ref:'DOC-02',proof:'公告 B 第3页',quote:'管理层变动',event:'管理层变动'}],
      ['窗口外修订',{...dossier,ref:'DOC-03',available:'2026-03-26',revision:'修订',quote:'利润修订为 90 万元'}]],
    review(v,state){
      requireValue(v.topic&&v.request,'请先填写问题和假设编号。');
      if(!v.id)return '待定位证券身份，仅作线索。未生成请求。';
      requireValue(v.period&&v.thesis&&v.counter&&v.evidence&&v.ref&&v.revision&&v.claim&&v.action,'请补报告期、证据和反证、版本及动作。');
      const key=JSON.stringify([v.id,v.period,v.request,v.revision]);
      const identity=JSON.stringify([v.topic,v.thesis,v.counter,v.evidence]);
      const card=state.get(key)??{identity,refs:new Map(),feedback:[]};
      requireValue(card.identity===identity,'原问题或假设不一致，请另建版本。');
      const prefix=[v.id,v.period,v.request,v.revision].join(' / ')+' · ';
      const prior=card.refs.get(v.ref);
      if(v.action==='登记证据'){
        requireValue(v.event&&v.proof&&v.quote&&day(v.start)<=day(v.available),'需核对来源位置、事件日与可见日。');
        const source=JSON.stringify([v.proof,v.quote,v.start,v.available,v.claim,v.event,v.cut]);
        requireValue(!prior||prior.source===source,'引用内容冲突，原记录保持不变。');
        if(day(v.available)>day(v.cut))return prefix+'窗口外资料 '+v.ref+'，单列事后修订，不改原判断。';
        if(!prior)card.refs.set(v.ref,{source,date:v.start,event:v.event,claim:v.claim,proof:v.proof,active:true});
        state.set(key,card);
      }else{
        requireValue(prior,'未找到该版本的原始引用，不能挂接。');
        if(v.action==='撤回引用')prior.active=false;
      }
      const refs=Array.from(card.refs.values());
      const gaps=refs.some(r=>!r.active)||!refs.some(r=>r.claim==='披露');
      const concurrent=refs.some((r,i)=>r.active&&refs.slice(i+1).some(t=>t.active&&r.date===t.date&&t.event!==r.event));
      const report=refs.map(r=>r.event+'（'+r.claim+' · '+r.proof+(r.active?'':' · 已撤回')+'）').join('、');
      let action='';
      if(v.action==='留存验证请求'||v.action.startsWith('记录')){
        requireValue(v.test&&v.horizon,'请补验证计划和期限。');
        const planKey=JSON.stringify([v.ref,v.test,v.horizon,prior.source]);
        requireValue(!card.plan||card.plan===planKey,'请求编号对应的内容或版本已变化。');
        if(v.action==='留存验证请求'){
          requireValue(!gaps&&prior.claim==='披露','缺少有效披露依据，不能建立请求。');
          action=card.plan?'重复请求，沿用原编号。':'已留存一条验证请求，未发送。';
          card.plan=planKey;
        }else{
          requireValue(card.plan,'无配对请求，拒绝回挂。');
          if(!card.feedback.includes(v.action))card.feedback.push(v.action);
        }
      }
      return prefix+report+'。'+(concurrent?'同日多事件，不能单独归因。':'')+
        (gaps?'缺证据，相关结论待复核。':'需核实反证及口径。')+action+card.feedback.join('、');
    }
  };
  const groups={pool:'2025-03 样本A',eligible:'100',rated:'90',notEligible:'4',missing:'完整批次',
    study:'3',score:'5',both:'4',cost:'1',research:'2025-03 样本A',method:'2025-03 样本A',reference:'对照 1'};
  const combination={
    title:'研究与因子的共同窗口',note:'逐期手填同一基准下的超额表现（基点），展示分母及局限，不从试排名单提取个股。',
    fields:[['pool','联合组时期与样本编号'],['research','研究组时期与样本编号'],['method','因子组时期与样本编号'],
      ['eligible','完整合格数'],['rated','有分数'],['notEligible','无资格数（池外）'],choice('missing','评分批次','完整批次','缺批'),
      ['reference','共同基准与版本'],['study','研究组净超额'],['score','因子组净超额'],['both','联合组毛超额'],['cost','联合组总成本']],
    examples:[['共同窗口',groups],['窗口不一致',{...groups,method:'2025-02 样本A'}],['当期缺批',{...groups,missing:'缺批',rated:''}]],
    review(v){
      const n=number(v.eligible),out=number(v.notEligible);
      requireValue(Number.isInteger(n)&&Number.isInteger(out)&&v.pool&&v.missing,'请核对资格、窗口与批次。');
      if(v.missing==='缺批')return v.pool+' · 缺批，合格 '+n+'，评分覆盖未知，无资格 '+out+'，不比较。';
      const m=number(v.rated,0,n);
      requireValue(Number.isInteger(m),'有分数必须为整数。');
      const label=v.pool+' · 评分 '+m+'/'+n+'，缺分 '+(n-m)+'，无资格 '+out+'。';
      if(!v.reference||!m||v.pool!==v.research||v.pool!==v.method)return label+'缺基准、无评分或窗口不一致，不比较。';
      const net=number(v.both,-1e6)-number(v.cost);
      const increment=x=>Number((net-number(x,-1e6)).toFixed(6));
      return label+'仅限共同样本。联合净超额 '+Number(net.toFixed(6))+' 基点，对研究组 '+increment(v.study)+'，对因子组 '+increment(v.score)+'。';
    }
  };
  const order={key:'EX-01',via:'人工',quantity:'10',cap:'10',limit:'9.50',open:'10',volume:'4',cash:'1000',reference:'10.25',
    fee:'1',actual:'10',side:'卖出',checkpoint:'已过发送点',events:'1|确认成交|4\n1|确认成交|4\n2|撤余超时|0'};
  const reconcile={
    title:'委托意图与回报核对',note:'手填合成记录。回报按每行「序号 | 类型 | 增量股数」填写，类型可用接受、确认成交、撤余超时、确认撤余。逾时只查原号。',
    fields:[['key','隔离意图编号'],choice('via','样例来源','人工','目标'),choice('side','手录方向','买入','卖出'),
      ['quantity','手录意图股数'],['cap','样例限额股数'],['limit','手录限价'],['open','参考开盘价（缺报价留空）'],['volume','参考可成交量'],
      ['cash','手录期初现金'],['actual','手录成交价格'],['reference','成本参考价'],['fee','该次确认费用'],
      choice('checkpoint','发送与撤回顺序','已过发送点','发送前撤回','发送后结果未知'),['events','回报流水','rows']],
    examples:[['撤余超时样例',order],['撤余有回执',{...order,events:order.events+'\n3|确认撤余|6'}],
      ['已成交后收到旧回报',{...order,key:'EX-02',events:'2|确认成交|10\n1|接受|0',volume:'10'}],
      ['开盘越价',{...order,key:'EX-03',side:'买入',limit:'10.50',open:'12',events:'1|接受|0'}]],
    review(v,state){
      requireValue(v.key&&v.side&&v.via&&v.checkpoint,'请核对意图、方向、来源与顺序。');
      const shares=x=>{const n=number(x,0,1e7);requireValue(Number.isInteger(n),'股数须为整数。');return n;};
      const cents=x=>{requireValue(/^\d{1,8}(\.\d{1,2})?$/.test(x),'金额请保留到分。');return Math.round(Number(x)*100);};
      const money=x=>{requireValue(Number.isSafeInteger(x),'金额超出精确范围。');return (x/100).toFixed(2);};
      const qty=shares(v.quantity),limit=cents(v.limit),buy=v.side==='买入';
      requireValue(qty>0&&limit>0&&qty<=shares(v.cap),'数量或价格无效，或超过同一限额。');
      const intent=JSON.stringify([qty,limit,v.side]);
      const old=state.get(v.key);
      requireValue(!old||old.intent===intent,'同号内容冲突。保留原记录 '+v.key+'，不另建。');
      if(v.checkpoint==='发送前撤回'){
        requireValue(!old,'已有发送记录，核对原编号。');
        state.set(v.key,{intent,stopped:true});
        return v.key+' · 发送前已撤回，停止旧意图。';
      }
      requireValue(!old?.stopped,'此前已撤回，不得沿用。');
      if(v.checkpoint==='发送后结果未知'){
        if(!old)state.set(v.key,{intent,events:new Map()});
        return v.key+' · 回执未知，只查原编号，不重发。';
      }
      const comparisons=new Map(old?.events);
      let repeats=0,filled=0,cancelled=0,late=false;
      for(const [n,kind,amount] of lines(v.events,3)){
        const seq=shares(n),q=shares(amount);
        requireValue(seq>0&&['接受','确认成交','撤余超时','确认撤余'].includes(kind)&&((kind.startsWith('确认'))===(q>0)),'检查回报类型或股数。');
        const prior=comparisons.get(seq);
        requireValue(!prior||(prior.kind===kind&&prior.q===q),'同一回报序号内容冲突。');
        if(prior)repeats++;
        comparisons.set(seq,{kind,q});
      }
      for(const [seq,r] of [...comparisons].sort(([a],[b])=>a-b)){
        requireValue(seq<=comparisons.size,'回报缺号，查原编号。');
        if(r.kind==='确认成交')filled+=r.q;
        if(r.kind==='确认撤余')cancelled+=r.q;
        if(r.kind==='撤余超时')late=true;
        requireValue(filled+cancelled<=qty,'回报超过原数量。');
      }
      const left=qty-filled-cancelled;
      let price='无可执行报价，不能核算开盘上限';
      if(v.open){
        const open=cents(v.open);
        requireValue(open>0,'报价须为正。');
        const cross=buy?open<=limit:open>=limit;
        price='开盘条件数量上限 '+(cross?Math.min(qty,shares(v.volume)):0)+' 股';
      }
      const actual=filled?cents(v.actual):0;
      requireValue(!filled||(actual>0&&(buy?actual<=limit:actual>=limit)),'已报成交价与限价冲突。');
      const fee=filled?cents(v.fee):0;
      const cash=money(cents(v.cash)+(buy?-1:1)*filled*actual-fee);
      const slippage=money(filled?(buy?1:-1)*(actual-cents(v.reference))*filled:0);
      state.set(v.key,{intent,events:comparisons});
      return v.key+' · '+(old?'沿用原意图':'隔离意图留存')+'，重复回报 '+repeats+'。'+price+'，已确认 '+filled+
        ' 股，'+(filled===qty?'全部成交':left?(late?'撤余待查 ':'仍待核 ')+left+' 股':'已撤余 '+cancelled+' 股')+
        '。现金 '+cash+'，费用 '+money(fee)+'，参考偏差 '+slippage+' 单列，不重复扣款。';
    }
  };

  const task={code:'A',job:'检查原件',node:'本机甲',runtime:'样例运行环境 v1',price:'1.00',pool:'2.50',
    status:'成功',at:'2025-02-01',operation:'收件',role:'研究',requested:'研究',evidence:'结果 1',ref:'C-01'};
  const flow={
    title:'任务收件与故障恢复演练',note:'任务按事件和工作类型去重。仅演示依赖关系，不签发权限、不涉及真实凭证或调度。',
    fields:[['code','演练事件编号'],['job','演练任务类型'],['node','手填运行节点'],['runtime','环境与版本说明'],['at','样例记录日期','date'],
      choice('role','允许范围样例','研究','未授权'),choice('requested','请求类别','研究','交易'),['price','单次预计费用（同币种）'],['pool','剩余预算（不明留空）'],
      ['ref','样例回执号'],['evidence','演练产物或错误标识'],
      choice('operation','演练步骤','收件','记录结果','重看断点'),choice('status','手填节点状态','成功','未登录','额度耗尽','来源失联','无回执','记录写失败')],
    examples:[['登记一个事件',task],['手录成功',{...task,operation:'记录结果'}],['下次无回执',{...task,operation:'记录结果',status:'无回执',at:'2025-02-02',ref:'C-02',evidence:''}],
      ['未授权请求',{...task,requested:'交易'}],['预算不明',{...task,pool:''}]],
    review(v,state){
      requireValue(v.node&&v.job&&v.code&&v.role&&v.requested&&v.operation&&v.status&&v.runtime,'未填写节点、环境、任务或权限。');
      day(v.at);
      const key=JSON.stringify([v.code,v.job]);
      const label=v.code+' · '+v.job+' · '+v.node+'。';
      if(v.role!=='研究'||v.requested!=='研究')return label+'范围不符，研究权限不可用于交易。';
      const prior=state.get(key);
      if(v.operation==='重看断点')return label+(!prior?'尚未收件。':prior.last?'已确认 '+prior.last+'，不重复执行。':'无已确认结果，先查原编号。');
      if(!v.pool||!v.price)return label+'预算或单价未核实，不安排任务。';
      if(number(v.price)>number(v.pool))return label+'余额不足，不安排任务。';
      if(v.operation==='收件'){
        if(prior)return label+'重复事件，沿用原任务。';
        state.set(key,{issues:new Map(),receipts:new Map()});
        return label+'仅留存一条演练任务。';
      }
      requireValue(prior&&v.ref,'先收件并提供回执号。');
      const identity=JSON.stringify([v.at,v.status,v.evidence,v.node,v.runtime]);
      requireValue(!prior.receipts.has(v.ref)||prior.receipts.get(v.ref)===identity,'同号回执冲突。');
      if(prior.receipts.has(v.ref))return label+'同一回执已核对。';
      requireValue(!prior.at||prior.at<=v.at,'旧回执不覆盖新状态。');
      if(v.status==='记录写失败')return label+'记录写失败，原结果不变，不能确认。';
      if(v.status==='成功')requireValue(v.evidence,'缺演练产物编号。');
      prior.receipts.set(v.ref,identity);prior.at=v.at;
      if(v.status==='成功')prior.last=[v.at,v.node,v.ref,v.evidence].join(' / ');
      else{
        const issue=JSON.stringify([v.node,v.status,v.evidence]);
        const refs=prior.issues.get(issue)??[];
        refs.push(v.ref);prior.issues.set(issue,refs);
        const problem={'未登录':'鉴权问题','额度耗尽':'额度耗尽','来源失联':'资料中断','无回执':'待查，禁止直接重试'}[v.status];
        return label+problem+'。未关闭 · '+refs.join('、')+'。此前已核 '+(prior.last||'无');
      }
      return label+'已手录 '+prior.last+'。仍未关闭问题 '+prior.issues.size+' 项。';
    }
  };
  const assets={id:'Q-01',version:'V1',batch:'B12',calc:'M3',lookup:'资料 A 表 2 页 8',figure:'24',term:'24',
    acl:'限本地',purpose:'本机研究',mode:'登记快照',result:'完整',cut:'2025-03-01',
    universe:'A|普通股|2024-01-01|2025-04-01\nB|普通股|2025-05-01|在市\nC|ETF|2024-01-01|在市'};
  const source={
    title:'版本追溯与历史资格',note:'每行按「身份 | 类别 | 上市日 | 退市生效日或在市」输入，假设市场与其他资格已核。副本仅存在本页内存。',
    fields:[['id','结果样例编号'],['version','交接快照版本'],['batch','输入批次编号'],['calc','手录方法版本'],
      ['lookup','手录资料页表'],['figure','引用数字'],['term','查找数字'],choice('acl','样例使用条件','限本地','允许报告引用','未知'),
      choice('purpose','资料拟用途','本机研究','公开报告'),choice('result','样例交付情况','完整','中断','仅说明','缺文件','损坏','鉴权失败','额度耗尽'),
      choice('mode','快照核对','登记快照','并列读回','从副本核对'),['cut','资格归属日','date'],['universe','资格记录','rows']],
    examples:[['普通股历史池',assets],['受限资料外传',{...assets,purpose:'公开报告'}],['换版中断',{...assets,version:'V2',result:'中断'}],
      ['两模块读回',{...assets,mode:'并列读回'}],['副本核对',{...assets,mode:'从副本核对'}]],
    review(v,state){
      requireValue(v.id&&v.version&&v.mode&&v.result&&v.acl&&v.purpose,'请填编号、版本、用途与操作。');
      if(v.acl==='未知'||(v.purpose==='公开报告'&&v.acl!=='允许报告引用'))return '缺许可，不允许报告引用或外传。';
      const old=state.get(v.id);
      const active=old?.active;
      if(v.result!=='完整')return v.result+'，未切换。可读完整版本 '+(active||'无')+'。';
      const packet=old?.versions.get(v.version);
      const describe=rec=>rec.version+' · '+rec.batch+' / '+rec.calc+' · '+rec.cut+' 普通股 '+(rec.pool.join('、')||'无')+
        '。'+(v.term===rec.figure?v.term+' 见 '+rec.lookup:'该数字未匹配');
      if(v.mode!=='登记快照'){
        requireValue(packet,'该版本尚无完整记录。');
        const a=JSON.parse(packet.snapshot), b=JSON.parse(v.mode==='并列读回'?packet.snapshot:packet.backup);
        requireValue(a.acl===v.acl,'须使用原件登记的许可条件。');
        requireValue(JSON.stringify(a)===JSON.stringify(b),'副本与原版不一致。');
        return (v.mode==='并列读回'?'研究与核对两次只读结果一致。':'内存副本与原查询一致。')+describe(b);
      }
      requireValue(v.batch&&v.calc&&v.lookup&&v.figure,'缺输入版本、结果或资料依据。');
      const pool=[],ids=new Set();
      for(const [id,type,start,end] of lines(v.universe,4)){
        requireValue(!ids.has(id)&&['普通股','ETF','期权'].includes(type),'重复身份或类别未识别。');
        ids.add(id);
        day(start);day(v.cut);
        if(end!=='在市')requireValue(day(end)>start,'资格区间错误。');
        if(type==='普通股'&&start<=v.cut&&(end==='在市'||v.cut<end))pool.push(id);
      }
      const snap={version:v.version,batch:v.batch,calc:v.calc,lookup:v.lookup,figure:v.figure,cut:v.cut,pool,universe:v.universe,acl:v.acl};
      const raw=JSON.stringify(snap);
      requireValue(!packet||packet.snapshot===raw,'同版不同内容，旧记录保留。');
      if(!packet){
        const chain=old??{versions:new Map()};chain.active=v.version;
        chain.versions.set(v.version,{snapshot:raw,backup:JSON.stringify(JSON.parse(raw))});state.set(v.id,chain);
      }
      return describe(snap)+(packet?'。重复登记不回退。':'。');
    }
  };
  const costs={gross:'20',fees:'5',delay:'4',stress:'20',count:'8',total:'10'};
  const sensitivity={
    title:'手填执行成本敏感性',note:'以同一期毛表现减去全部费用和延迟损耗，单位为基点。仅作算术核对。',
    fields:[['gross','毛表现'],['fees','全部费用'],['delay','延迟损耗'],['stress','附加压力成本'],['count','覆盖期数'],['total','应有期数']],
    examples:[['成本压力',costs],['零覆盖',{...costs,count:'0'}]],
    review(v){
      const count=number(v.count),total=number(v.total);
      requireValue(count<=total&&Number.isInteger(count)&&Number.isInteger(total),'覆盖期数不合规。');
      if(!count)return '缺覆盖，无法核对。';
      const normal=number(v.gross,-1e9)-number(v.fees)-number(v.delay),stress=normal-number(v.stress);
      return count+'/'+total+' 期'+(count<total?'，仅限已覆盖范围':'')+'。净表现 '+Number(normal.toFixed(6))+'，压力后 '+Number(stress.toFixed(6))+' 基点。'+
        (normal>=0&&stress<0?'压力后转负。':'');
    }
  };
  const panels={macro:[context],personal:[policy],research:[casebook],opportunities:[combination],execution:[reconcile,sensitivity],
    infrastructure:[flow],data:[source]};
  for(const [name,specs] of Object.entries(panels))checks[name]=(root,ctx)=>{
    for(const spec of specs){
      const item=document.createElement('section');root.append(item);panel(item,ctx,spec);
    }
  };
})();

