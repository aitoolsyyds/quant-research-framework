'use strict';
const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const read = name => fs.readFileSync(__dirname + '/' + name, 'utf8');
const source = read('drafts.js');
const esc = s => String(s).replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('>','&gt;');
const click = button => button.onclick({isTrusted:true,currentTarget:button});

test('no side effects outside preview or when called before mounting', () => {
  const window = {};
  vm.runInNewContext(source,{window});
  assert.deepEqual(Object.keys(window),['PortalDrafts']);
  assert.equal(window.PortalDrafts(null,'personal'),undefined);
  assert.equal(window.PortalDrafts({closest:()=>null},'quant'),undefined);
  assert.doesNotMatch(source, /localStorage|sessionStorage|indexedDB|fetch\(|XMLHttpRequest|\.submit\(|requestSubmit|dispatchEvent|\.click\(/);
});

// Minimal offline DOM double. Use the real editor's field list, including select options.
function fixture() {
  const window = {};
  vm.runInNewContext(read('studies.js') + source, {window});
  const stub = () => ({value:'',textContent:''});
  const picker = {...stub(),replaceChildren(...options){this.options=options;}};
  const buttons = ['保存','恢复','删除'].map(textContent=>({textContent}));
  const status = stub(), main = {querySelector:()=>host};
  const formal = {parentElement:main,hidden:true,id:'formal'};
  let page, box, fields, render, listener, notify;
  const bar = {
    setAttribute(){}, querySelector:s=>s==='select'?picker:status,querySelectorAll:()=>buttons,
    remove(){this.parentElement=null;},contains:()=>false
  };
  const doc = {
    createElement:t=>t==='option'?stub():bar,
    querySelector:()=>({getAttribute:()=>'#'+page}),
    defaultView:{MutationObserver:class { constructor(fn){notify=fn;} observe(){} disconnect(){} }}
  };
  const root = {id:'content',isConnected:true,ownerDocument:doc,closest:()=>main,parentElement:formal};
  const host = {
    parentElement:main,isConnected:true,prepend:b=>{b.parentElement=host;},
    querySelectorAll:s=>s.includes('data-study="inputs"')?[box]:[],
    addEventListener:(k,fn)=>{listener=fn;},removeEventListener:()=>{listener=null;}
  };
  function draw(name) {
    page = name;
    render = {querySelector:stub};
    window.PortalSections[name](render,{esc});
    const html = render.innerHTML.split('data-study="inputs">')[1].split('</div>')[0];
    const panel = {closest:()=>panel,querySelectorAll:s=>s.includes('target')?[stub()]:[]};
    box = {parentElement:host,closest:s=>s==='.panel'?panel:null,querySelector:()=>true,querySelectorAll:()=>fields};
    fields = [...html.matchAll(/<(input|select) data-study="(\w+)"[^>]*>(.*?)(?:<\/select>|<\/label>)/g)]
      .map(([,tag,key,body])=>({
        parentElement:box, dataset:{study:key},value:'',type:tag==='select'?'select-one':'text',
        options:tag==='select'?[{value:''},...[...body.matchAll(/<option>([^<]+)</g)].map(m=>({value:m[1]}))]:undefined,
        validity:{valid:true},matches:s=>s.startsWith('label'),closest:()=>null,cloneNode:()=>({validity:{valid:true}})
      }));
  }
  return {
    mount(name){draw(name);return window.PortalDrafts(root,name);},
    redraw(){draw(page);notify([{target:host}]);},
    field:key=>fields.find(f=>f.dataset.study===key),fields:()=>fields,
    edit(key,value){const target=this.field(key);target.value=value;listener({target});},
    buttons, picker, status, bar, formal
  };
}

test('explicit save and restore across pages, no automatic copy or cross-page matching', () => {
  const a = fixture(), [save,restore,del] = a.buttons;
  a.mount('quant');
  click(save);
  assert.match(a.status.textContent,/空白/);
  a.edit('hypothesis','未保存');
  a.mount('quant');
  assert.equal(a.field('hypothesis').value,'');
  assert.ok(restore.disabled);
  a.edit('hypothesis','<研究甲>');
  save.onclick({isTrusted:false,currentTarget:save});
  assert.ok(restore.disabled);
  click(save);
  a.mount('evolution');
  assert.ok(restore.disabled);
  a.edit('hypothesis','乙');
  click(save);
  a.mount('quant');
  assert.equal(a.field('hypothesis').value,'');
  click(restore);
  assert.equal(a.field('hypothesis').value,'<研究甲>');
  click(del);
  assert.match(a.status.textContent,/再次/);
  click(del);
  assert.ok(restore.disabled);
  assert.equal(a.field('hypothesis').value,'<研究甲>');
  a.mount('evolution');
  click(restore);
  assert.equal(a.field('hypothesis').value,'乙');
  const b = fixture();
  b.mount('evolution');
  assert.ok(b.buttons[1].disabled);
});

test('conflicts require the same request twice, edits cancel confirmation', () => {
  const a = fixture(), [save,restore] = a.buttons;
  a.mount('personal');
  a.edit('budget','10');
  click(save);
  a.edit('budget','20');
  click(save);
  assert.match(a.status.textContent,/覆盖已保存/);
  click(restore);
  assert.equal(a.field('budget').value,'20');
  a.edit('budget','30');
  click(restore);
  assert.equal(a.field('budget').value,'30');
  click(restore);
  assert.equal(a.field('budget').value,'10');
  a.edit('budget','40');
  click(save); click(save);
  a.redraw(); click(restore);
  assert.equal(a.field('budget').value,'40');
});

test('changed schema, duplicate or readonly fields, stale bindings and non-preview are rejected', () => {
  const a = fixture(), [save,restore] = a.buttons;
  const release = a.mount('quant');
  a.edit('hypothesis','H');
  a.edit('method','短线 ROC10 追涨');
  click(save);
  a.redraw();
  a.field('method').options.pop();
  click(restore); click(restore);
  assert.equal(a.field('hypothesis').value,'');
  a.redraw();
  a.fields().push(a.field('method'));
  click(restore);
  assert.equal(a.bar.parentElement,null);
  a.redraw();
  a.field('control').readOnly=true;
  click(restore);
  assert.equal(a.field('hypothesis').value,'');
  a.redraw();
  a.formal.hidden=false;
  click(restore);
  assert.equal(a.field('hypothesis').value,'');
  release();
  assert.equal(save.onclick,null);
  assert.equal(a.bar.parentElement,null);
});

// Extra offline integration coverage when the test runner provides jsdom.
let jsdom;
try { jsdom = require.resolve('jsdom'); } catch {}
if (jsdom) {
  const {JSDOM} = require('jsdom');
  function portal() {
    const dom = new JSDOM(read('../index.html'));
    const {document} = dom.window;
    document.body.replaceChildren(document.getElementById('portal').content.cloneNode(true));
    const window = {};
    const ctx = vm.createContext({window, document});
    for (const name of ['studies','policy','filings','review','evidence','quality','allocation','drafts'])
      vm.runInContext(read(name+'.js'),ctx);
    const host = document.getElementById('business'), root = document.getElementById('content');
    host.hidden=false;
    const get = s => host.querySelector(s);
    function mount(page) {
      host.replaceChildren();
      document.getElementById('navigation').innerHTML='<a aria-current="page" href="#'+page+'"></a>';
      function draw(fn,manual=false) {
        if (!fn) return;
        const node = document.createElement('section');
        if (manual) node.className='manual-review';
        host.append(node);
        fn(node,{esc,boards:[],index:0});
      }
      draw(window.PortalSections[page]);
      draw(window.PortalSections[{personal:'policy',research:'filings',data:'quality'}[page]]);
      draw(window.PortalChecks[page],true);
      return window.PortalDrafts(root,page);
    }
    return {mount,get,host,root,bar:()=>get('[aria-label="本标签页手填草案"]'),dom};
  }
  test('preview template and original renderers expose only supported groups', () => {
    const p = portal();
    for (const [page,count] of Object.entries({personal:3,research:2,macro:2,quant:1,evolution:1,opportunities:1,data:4,factors:5,portfolio:3})) {
      p.mount(page);
      const choices = p.bar().querySelector('select');
      assert.equal(choices.length,count,page+' '+choices.textContent);
      assert.equal(p.root.children.length,0);
      assert.ok([...p.bar().querySelectorAll('button')].every(b=>b.type==='button'));
    }
    p.mount('execution');
    assert.equal(p.bar(),null);
    p.dom.window.close();
  });
  test('all supported groups round-trip independently, including repeated names and defaults', () => {
    const p = portal();
    const cases = {
      personal:['study:budget','policy:quote','entry:budget'],
      macro:['study:event','entry:effect'],
      research:['f:expected','entry:topic'],
      quant:['study:hypothesis'], evolution:['study:hypothesis'], opportunities:['entry:reference'],
      data:['key:chain','key:mapping','key:amount','key:quotes'],
      factors:['field:hypothesis','field:members','field:price','field:pairs','field:train'],
      portfolio:['allocation:scores','allocation:logs','allocation:cov']
    };
    const select = (key,i) => {
      const [attr,name] = key.split(':');
      const picker = p.bar().querySelector('select');
      picker.selectedIndex=i;
      picker.onchange();
      return p.get('[data-'+attr+'="'+name+'"]');
    };
    for (const [page,keys] of Object.entries(cases)) {
      p.mount(page);
      const save = p.bar().querySelector('button');
      keys.forEach((key,i) => {
        const f = select(key,i);
        if (['data','factors'].includes(page)) {
          click(save);
          assert.match(p.bar().textContent,/预填示例/);
        }
        f.value=page+i;
        f.dispatchEvent(new p.dom.window.Event('input',{bubbles:true}));
        assert.equal(p.bar().querySelector('select').selectedIndex,i);
        click(save);
        assert.match(p.bar().querySelector('p').textContent,/已保存/,key);
      });
    }
    for (const [page,keys] of Object.entries(cases)) {
      p.mount(page);
      keys.forEach((key,i) => {
        const f = select(key,i);
        assert.notEqual(f.value,page+i);
        const restore = p.bar().querySelectorAll('button')[1];
        click(restore);
        if (p.bar().querySelector('p').textContent.includes('再次')) click(restore);
        assert.equal(f.value,page+i,key);
      });
    }
    p.dom.window.close();
  });
  test('controlled values are never copied and contextual conflicts block restoration', () => {
    const p = portal();
    p.mount('macro');
    p.get('[data-study="event"]').value='A';
    click(p.bar().querySelector('button'));
    p.mount('macro');
    const candidate = p.get('[data-study="candidate"]');
    candidate.innerHTML='<option value="0">07T</option>';
    click(p.bar().querySelectorAll('button')[1]);
    assert.equal(candidate.value,'0');
    assert.equal(p.get('[data-study="event"]').value,'');
    assert.match(p.bar().textContent,/取消关联/);
    p.mount('personal');
    p.bar().querySelector('select').selectedIndex=1;
    p.get('[data-policy="quote"]').value='规则';
    p.get('[data-policy="alias"]').value='DEMO';
    click(p.bar().querySelector('button'));
    assert.match(p.bar().textContent,/别名须留空/);
    p.mount('personal');
    p.bar().querySelector('select').selectedIndex=1;
    p.bar().querySelector('select').onchange();
    assert.ok(p.bar().querySelectorAll('button')[1].disabled);
    p.mount('quant');
    p.get('[data-study="hypothesis"]').value='H';
    p.get('[data-study="calculation"]').value='正确';
    click(p.bar().querySelector('button'));
    p.mount('quant');
    click(p.bar().querySelectorAll('button')[1]);
    assert.equal(p.get('[data-study="hypothesis"]').value,'H');
    assert.equal(p.get('[data-study="calculation"]').value,'');
    assert.equal(p.get('[data-study="base"]').disabled,true);
    p.dom.window.close();
  });
  test('real study editor survives remount, no synthetic input or original save, stale results cleared', async () => {
    const p=portal();
    p.mount('personal');
    const input=()=>p.get('[data-study="budget"]');
    input().value='1000';
    p.get('[data-study="currency"]').value='USD';
    click(p.bar().querySelector('button'));
    p.mount('quant');
    p.mount('personal');
    let events=0;
    for(const type of ['input','change','submit']) p.host.addEventListener(type,()=>events++);
    p.get('[data-study="diff"]').textContent='旧对照';
    click(p.bar().querySelectorAll('button')[1]);
    assert.equal(input().value,'1000');
    assert.equal(p.get('[data-study="currency"]').value,'USD');
    assert.equal(p.get('[data-study="diff"]').textContent,'');
    assert.equal(events,0);
    assert.equal(p.get('[data-study="base"]').disabled,true);
    const section=input().closest('section.panel').parentElement;
    const copy=section.cloneNode(true);
    section.remove();
    await Promise.resolve();
    assert.equal(p.bar().querySelector('select').length,2);
    p.host.append(copy);
    await Promise.resolve();
    assert.equal(p.bar().querySelector('select').length,3);
    p.dom.window.close();
  });
}
