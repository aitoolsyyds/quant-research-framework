from filing_history import *
import subprocess
def notice():
    base='1499494/000147793224008116/'
    p='dxf_ex993.htm'
    raw,_=fetch(base+p)
    root=O/'01_原始数据源/SEC/原始申报文件'/base
    pages=re.findall(r'<img src="([\w.-]+\.jpg)">',(root/p).read_text(),re.I)
    check(pages==['dxf_ex993img1.jpg','dxf_ex993img2.jpg'],'notice changed')
    result=[]
    for name in pages:
        dst=root/name
        guard(dst)
        url='https://www.sec.gov/Archives/edgar/data/'+base+name
        receipt=dst.with_suffix('.jpg.json')
        if not dst.exists():
            time.sleep(.5)
            with urlopen(Request(url,headers={'User-Agent':'Quant research contact contact.invalid'}),timeout=35) as r:
                b=r.read(10000000)
                check(r.geturl()==url and r.status==200 and b.startswith(bytes.fromhex('ffd8')) and b.endswith(bytes.fromhex('ffd9')),'JPEG')
            tmp=dst.with_suffix('.part')
            tmp.write_bytes(b)
            write(receipt,dict(url=url,at=now(),sha256=sha(tmp)))
            tmp.replace(dst)
        rec=read(receipt)
        check(rec['sha256']==sha(dst) and rec['url']==url,'page')
        text=subprocess.check_output(['/opt/homebrew/bin/tesseract',str(dst),'stdout'],text=True)
        result.append(dict(image=rec,ocr=text))
        print([l for l in text.splitlines() if re.search('125|480|60,000|Decemb',l)][:8])
    write(Q/'DXF_notice.json',dict(source=raw,pages=result,usage='OCR is a locator only'))
if __name__=='__main__':
    guard()
    with external_output_lock(M/'申报.lock'):notice()
