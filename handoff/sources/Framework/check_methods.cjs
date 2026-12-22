// Run from Framework with Windows Node. Isolated fixtures travel only through pipes.
const {execFileSync}=require('node:child_process')
const cwd='/home/LOCAL_USER/quant-migration/restore/t7/计算结果/Windows-MVP/Framework'
const data=execFileSync('wsl.exe',['-d','Ubuntu-24.04','--cd',cwd,'--','python3','-B','check_historical.py','--emit-fixtures'],{encoding:'utf8',windowsHide:true}).trim().split(/\r?\n/)
const samples=data.pop()
console.log(data.join('\n'))
for(const [file,input] of [['check_windows_ui.js',''],['check_history.js',''],['check_history.js',samples]]){
 const env={...process.env,WINDOW_RECEIPT:'51154c5f6f452b91',TEST_METHODS:input?'1':'0'}
 console.log(execFileSync(process.execPath,['-e',require('node:fs').readFileSync(file,'utf8')],{env,input,encoding:'utf8',windowsHide:true}).trim())
}
