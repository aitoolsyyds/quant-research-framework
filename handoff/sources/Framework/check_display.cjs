// Local one-shot HTTP read. Pass the response only through memory. Never print private fields.
const assert=require('node:assert/strict'),fs=require('node:fs'),cp=require('node:child_process')
const cwd='/home/LOCAL_USER/quant-migration/restore/t7/计算结果/Windows-MVP/Framework'
const run=cp.spawnSync('wsl.exe',['-d','Ubuntu-24.04','--cd',cwd,'--','python3','-B','-c',`
import portal,json,http.client,threading
with portal.HTTPServer(('127.0.0.1',0),portal.Handler) as s:
    worker=threading.Thread(target=s.serve_forever,daemon=True)
    worker.start()
    def get(path,origin=None):
        conn=http.client.HTTPConnection(*s.server_address,timeout=30)
        headers={'X-MVP':'1','X-MVP-Request':__import__('uuid').uuid4().hex}
        if origin:headers['X-MVP-From']=origin
        conn.request('GET',path,headers=headers)
        resp=conn.getresponse()
        assert resp.status==200
        if path.startswith('/?'):
            assert resp.read()==(portal.HERE/'index.html').read_bytes()
            conn.close()
            return
        obj=json.loads(resp.read())
        conn.close()
        return obj
    try:
        first=get('/api/portal/selection')
        get('/?from='+first['request_id'])
        item=get('/refresh',first['request_id'])
        assert first['task']==item['task'] and first['version']==item['version_key']
        assert item['from_request']==first['request_id']
        events=get('/history')
        index=next(i for i,x in enumerate(events) if x['checked']==item['checked'] and x['task']==item['task'])
        start=next(i for i,x in enumerate(events) if x.get('request_id')==first['request_id'])
        assert start<index and events[start]['entry']=='selection' and events[index]['entry']=='desk'
        print(json.dumps([item,events[start:index+1]],allow_nan=False))
    finally:
        s.shutdown()
        worker.join()
`],{encoding:'utf8',maxBuffer:4<<20,windowsHide:true})
assert.equal(run.status,0,'loopback delivery failed')
const [item,events]=JSON.parse(run.stdout)
const html=fs.readFileSync('index.html','utf8')
class Element {
 constructor(){this.children=[];this.value='';this.textContent=''}
 append(x){this.children.push(x)}
 replaceChildren(){this.children=[]}
}
const ui=Object.fromEntries([...html.matchAll(/ id="([^"]+)"/g)].map(m=>[m[1],new Element()]))
const document={createElement:()=>new Element(),getElementById:id=>ui[id]}
const store={getItem:()=>null,setItem:()=>{}}
let mode='normal'
async function fetch(path,opts){
 let data
 if(path==='/holdings')data={revision:0,items:[],history:[],changed:0}
 else if(path==='/history'){
   data=structuredClone(events)
   if(mode==='drift')data[0].version_key='previous'
   if(mode==='missing')data.shift()
   if(mode==='bad_origin')data[0].entry='desk'
   if(mode==='duplicate')data.unshift(data[0])
   if(mode==='middle')data.splice(1,0,{...data[0],request_id:'other',release_state:'withdrawn'})
   if(mode==='superseded')data.push({...data.at(-1),checked:'later',release_state:'withdrawn'})
   if(mode==='same')data.push({...data.at(-1),checked:'later'})
 }else{
   assert.equal(path,'/refresh')
   assert.equal(opts.headers['X-MVP-From'],item.from_request)
   data=structuredClone(item)
   if(mode==='plan')data.calendar_plan.long.phase='wrong'
   if(mode==='time')data.freshness.windows.short.timely++
   if(mode==='amount')data.reports[0].tampered=true
   if(mode==='clock')data.lines.long.archive.cutoff='wrong'
   if(mode==='permission')data.current='authorized'
 }
 return {ok:true,json:async()=>data}
}
const script=html.split('<script>')[1].split('</script>')[0]
const ready=new Function('document','fetch','window','location','localStorage','crypto','let ready;'+script.replace('onclick=refresh;refresh()','onclick=refresh;ready=refresh()')+'\nreturn ready')(document,fetch,{addEventListener(){}},{protocol:'http:',hostname:'127.0.0.1',search:'?from='+item.from_request},store,{randomUUID:()=>item.request_id,subtle:globalThis.crypto.subtle})
;(async()=>{
 await ready
 assert(ui.state.textContent.includes('核对成功'),'initial delivery')
 assert(!ui.handoff.hidden&&ui.handoff.textContent.includes('状态一致'))
 for(const [k,msg] of Object.entries({drift:'状态不同',missing:'未能核实',bad_origin:'未能核实',duplicate:'未能核实',middle:'期间有版本变动'})){
   mode=k
   await ui.refresh.onclick()
   assert(!ui.handoff.hidden&&ui.handoff.textContent.includes(msg),mode)
   assert(ui.state.textContent.includes('核对成功'))
 }
 console.log('Entry → desk two HTTP receipts, five handoff faults, original verified',item.from_request,item.request_id)
 for(mode of ['plan','time','amount','clock','permission','superseded','same','normal']){
   await ui.refresh.onclick()
   const ok=['same','normal'].includes(mode)
   assert.equal(ui.state.textContent.includes('核对成功'),ok,mode)
   for(const id of ['calendarPlan','boards','history','research','gapReview','freshness','filings','personal','methods']){
     assert.equal(ui[id].children.length>0,ok,mode+' '+id)
   }
 }
 console.log('Local HTTP → JS display, 5 payload changes, intervening withdrawal, duplicate and recovery passed',item.task)
})()
