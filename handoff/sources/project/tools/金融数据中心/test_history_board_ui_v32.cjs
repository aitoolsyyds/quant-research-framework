const fs = require('node:fs')
const vm = require('node:vm')
const assert = require('node:assert/strict')
const crypto = require('node:crypto')
const page = fs.readFileSync(process.argv[2], 'utf8')
assert.equal(crypto.createHash('sha256').update(page).digest('hex'),'1cc61983b74e404bdf768d3a90be21d3efc9ccf3808c0fcf86642d89a39438ed')
class Element {
  children = []
  replaceChildren(...a) { this.children=a }
  setAttribute(k,v) { this[k]=v }
  append(node){ this.children.push(node) }
}
const dom=Object.fromEntries([...page.matchAll(/ id="(.*?)"/g)].map(m=>[m[1],new Element()]))
dom.data.textContent=page.split('application/json">')[1].split('</script>')[0]
const spec=JSON.parse(dom.data.textContent)
const env={Option:class {constructor(name,value){this.name=name; this.value=value}},
  document:{getElementById:k=>dom[k], createElement:()=>new Element()}}
vm.runInNewContext(page.split('<script>')[1].split('</script>')[0],env,{timeout:3000})
let checked=0, seats=0
for(const lane of ['long','short']){
  dom[lane].onclick()
  const days=Object.keys(spec.periods[lane]).sort()
  assert.equal(dom.date.value,days.at(-1))
  assert(dom.next.disabled)
  for (let i=days.length-1;i>=0;i--){
    const d=days[i]
    assert.equal(dom.date.value,d)
    assert.equal(dom.year.value,d.slice(0,4))
    for (const k of spec.keys[lane]){
      dom.method.value=k
      dom.method.onchange()
      const v=spec.top[k+d]
      const rows=dom.records.children
      assert.equal(rows.length,v.length)
      assert.equal(Boolean(dom.caution.textContent),v.length<20)
      assert(dom.title.textContent.includes(d))
      for(let n=0;n<rows.length;n++){
        const cells=rows[n].children
        assert.equal(cells.length,lane==='long'?7:6)
        assert.equal(cells[0].textContent,n+1)
        assert.equal(cells[2].textContent,'SHARADAR:'+v[n][0])
        assert.equal(cells[3].textContent,v[n][2].toFixed(4))
        seats++
      }
      checked++
    }
    if(i)dom.prev.onclick()
  }
  assert(dom.prev.disabled)
  dom.next.onclick()
  assert.equal(dom.date.value,days[1])
  dom.year.value='2020'
  dom.year.onchange()
  assert.equal(dom.date.value,'2020-12-31')
}
assert.equal(checked,6192)
assert.equal(seats,123436)
console.log(JSON.stringify({checked,seats,mode:'Node isolated script with DOM test doubles, no visual browser check'}))
