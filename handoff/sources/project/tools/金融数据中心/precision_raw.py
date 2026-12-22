"""Recompute precision directly from the vendor ZIP with a separate CSV and base-ten reader."""
import csv,io,os,subprocess,tempfile,sys,zipfile,shutil
from collections import Counter
from decimal import Decimal
from pathlib import Path
from center import V,M,guard,sha,read,check,external_output_lock
from governance import WORK,SNAP,PLAN,RULE
from evidence import acquisition,save_new
from precision_scan import OUT as SCAN,POLICY as BASE

SCRIPT=Path(__file__)
OUT=WORK/'原包独立精度'/sha(SCRIPT)[:16]
SDK=Path('/Library/Developer/CommandLineTools/SDKs/MacOSX26.5.sdk')
POLICY=dict(BASE,目标='从原始压缩包按独立流程逐行计数，检查最小必需十进制范围、空值、符号及格式。',
 核验依据='逐表绑定原包 SHA 和 CRC。独立字节解析器按原字段顺序处理，逐年输出，各字段在汇总时与标准分区逐项对账。',
 独立验收='用 Python CSV、Decimal 和人工日期边界检查字节解析器，全包结果与标准化分区 SQL 全量对照。证据独立限于程序，非独立行情来源。',
 失败恢复='按表存档。只对缺件重读原包。原件或工具不符时停止，保留已有版本。')
SOURCE=r"""
#include <cstdio>
#include <cstdlib>
#include <string>
#include <vector>
#include <map>
#include <algorithm>
#include <iostream>
using namespace std;
static void require(bool ok) { if(!ok){cerr<<"bad csv or arguments"<<endl;exit(5);} }
struct Stat {
    long long blank=0,bad=0,negative=0,zeros=0,sci=0,frac=0,above=0;
    int whole=0,places=0;
    map<int,long long> scales;
    static bool date(const string &s) {
        if(s.size()!=10 || s[4]!='-' || s[7]!='-') return false;
        for(int i=0;i<10;i++) if(i!=4 && i!=7 && !(s[i]>='0'&&s[i]<='9')) return false;
        int y=stoi(s.substr(0,4)),m=stoi(s.substr(5,2)),d=stoi(s.substr(8,2));
        int days[]={0,31,28,31,30,31,30,31,31,30,31,30,31};
        if(y%4==0 && (y%100!=0 || y%400==0))days[2]=29;
        return y>0 && m>=1 && m<=12 && d>=1 && d<=days[m];
    }
    void add(const string& s,int type) {
        if(s.empty()){blank++;return;}
        if(type==-4)return;
        if(type==-3){bad+=!date(s);return;}
        if(type==-2){bad+=s!="Y" && s!="N";return;}
        int i=(s[0]=='+'||s[0]=='-'),n=s.size(),digits=0,dot=-1,first=-1,last=-1;
        for(;i<n;i++) {
            if(s[i]=='.' && dot<0){dot=digits;continue;}
            if(s[i]<'0'||s[i]>'9')break;
            if(s[i]!='0'){if(first<0)first=digits;last=digits;}
            digits++;
        }
        if(!digits){bad++;return;}
        if(dot<0)dot=digits;
        if(i<n) {
            if(s[i]!='E'&&s[i]!='e'){bad++;return;}
            i++;
            bool neg=i<n&&s[i]=='-';
            if(i<n&&(neg||s[i]=='+'))i++;
            if(i==n||n-i>3){bad++;return;}
            int e=0;
            for(;i<n;i++){
                if(s[i]<'0'||s[i]>'9'){bad++;return;}
                e=e*10+s[i]-'0';
            }
            dot+=neg?-e:e;
            sci++;
        }
        scales[digits-dot]++;
        if(first<0){zeros++;return;}
        negative+=s[0]=='-';
        int scale=max(0,last+1-dot);
        frac+=scale>0;
        above+=type>=0 && scale>type;
        whole=max(whole,dot-first);
        places=max(places,scale);
    }
};
int main(int argc,char **argv) {
    require(argc>=4);
    int k=stoi(argv[1]),n=(argc-2)/2;
    require(argc==2*n+2 && k<n && k>=-1);
    vector<int> type(n);
    vector<string> row(n);
    for(int i=0;i<n;i++)type[i]=stoi(argv[i+2]);
    map<string,vector<Stat>> parts;
    map<string,long long> counts;
    bool header=true;
    int col=0,state=0; // start, bare, quoted, closed quote
    auto finish=[&](){
        require(col+1==n);
        if(header) {
            for(int i=0;i<n;i++)require(row[i]==argv[2+n+i]);
            header=false;
        }else{
            string year=k<0?"ALL":"year="+row[k].substr(0,4);
            auto &v=parts[year];
            if(v.empty())v.resize(n);
            counts[year]++;
            for(int i=0;i<n;i++)v[i].add(row[i],type[i]);
        }
        for(auto &s:row)s.clear();
        col=state=0;
    };
    static char buf[1<<18];
    bool afterCR=false;
    while(size_t size=fread(buf,1,sizeof buf,stdin))for(size_t i=0;i<size;i++){
        char c=buf[i];
        if(afterCR){afterCR=false;if(c=='\n')continue;}
        if(state==2){if(c=='"')state=3;else row[col]+=c;continue;}
        if(c=='\n'||c=='\r'){finish();afterCR=(c=='\r');continue;}
        if(c==','){require(++col<n);state=0;continue;}
        if(c=='"'){require(!state||state==3);if(state==3)row[col]+=c;state=2;continue;}
        require(state!=3);
        row[col]+=c;state=1;
    }
    require(!ferror(stdin)&&state!=2);
    if(state||col)finish();
    require(!header&&!parts.empty());
    for(const auto& part:parts){
        cout<<part.first<<" "<<counts.at(part.first)<<"\n";
        for(const auto& v:part.second){
            cout<<v.blank<<" "<<v.bad<<" "<<v.negative<<" "<<v.zeros<<" "<<v.sci<<" "<<v.frac<<" "<<v.above<<" "<<v.whole<<" "<<v.places;
            for(auto [key,value]:v.scales)cout<<" "<<key<<"="<<value;
            cout<<"\n";
        }
    }
}
"""
def build(folder):
    env={**os.environ,**{k:str(folder) for k in ('TMPDIR','HOME','TEMP','TMP','CLANG_MODULE_CACHE_PATH','XDG_CACHE_HOME')}}
    binary=folder/'count'
    opts=['/usr/bin/clang++','-isysroot',str(SDK),'-O3','-std=c++17','-fno-modules','-x','c++']
    subprocess.run(opts+['-','-o',str(binary)],input=SOURCE.encode(),check=True,env=env)
    return binary,dict(options=opts,version=subprocess.check_output([opts[0],'--version'],text=True,env=env),
        sdk=sha(SDK/'SDKSettings.json'),driver=sha(Path(opts[0])),binary=sha(binary))

def count(binary,fields,annual,source):
    types={'text':-4,'date':-3,'flag':-2}
    names=[f['name'] for f in fields]
    args=[str(binary),str(names.index('date') if annual else -1)]
    for f in fields:
        val=f['places'] if f['places'] is not None else -1
        args.append(str(types.get(f['kind'],val)))
    out={}
    with tempfile.TemporaryFile(dir=binary.parent) as dst:
        with subprocess.Popen(args+names,stdin=subprocess.PIPE,stdout=dst) as p:
            with p.stdin:shutil.copyfileobj(source,p.stdin,1<<20)
            check(p.wait()==0,'independent raw reader')
        dst.seek(0)
        while title:=dst.readline():
            key,n=title.decode().split()
            check(key not in out,'duplicate year')
            stats={}
            for name in names:
                data=dst.readline().decode().split()
                check(len(data)>=9,'incomplete stat')
                values=list(map(int,data[:9]))
                scales={k:int(v) for k,v in (item.split('=') for item in data[9:])}
                stats[name]=dict(zip(('blank','bad','negative','zeros','scientific','nonintegral',
                    'above_declared','integer_digits','fraction_digits'),values),scale=scales)
            out[key]=dict(rows=int(n),stats=stats)
    return out

def controls(binary):
    fields=[dict(name=name,kind=kind,places=1) for name,kind in zip(['date','memo','ok','x'],['date','text','flag','number'])]
    tokens=['0.0','-0','0E-4','+02.000','1.50E+01','-.123','1e-12','-0010.30','1.',
        '999999999999999999999999999999999999999.0','30e-2','001.0001e+03']
    buf=io.StringIO()
    w=csv.writer(buf)
    w.writerow([f['name'] for f in fields])
    for token in tokens+['','1e1234','NaN','1.1.1',' 1','+']:
        w.writerow(['2000-02-29','a,"b"\nnext','Y',token])
    w.writerow(['1900-02-29','','T','01'])
    raw=buf.getvalue().rstrip('\r\n').encode()
    a=count(binary,fields,True,io.BytesIO(raw))
    bad=a['year=1900']['stats']
    check(bad['date']['bad']==bad['ok']['bad']==bad['memo']['blank']==1,'date/flag tests')
    got=a['year=2000']['stats']['x']
    vals=[Decimal(x) for x in tokens]
    check(got==dict(blank=1,bad=5,scientific=5,zeros=3,negative=2,nonintegral=5,
        above_declared=2,integer_digits=39,fraction_digits=12,
        scale=dict(Counter(str(-x.as_tuple().exponent) for x in vals))),'numeric test '+str(got))
    return len(tokens)+7

def run(tables):
    guard(OUT,1<<30)
    OUT.mkdir(exist_ok=True,parents=True)
    base=SCAN/'范围.json'
    cfg=read(base)
    check(cfg['inputs']==acquisition()['tables'] and cfg['plan']==sha(PLAN),'wrong inputs')
    with tempfile.TemporaryDirectory(dir=OUT) as d:
        binary,compiler=build(Path(d))
        binding=save_new(OUT/'绑定.json',dict(program=sha(SCRIPT),snapshot=V,version=RULE,plan=sha(PLAN),
                    baseline=sha(base),policy=POLICY,compiler=compiler,tests=controls(binary)))
        refs={}
        for t in tables or sorted(cfg['typed'],key=lambda k:cfg['inputs'][k]['bytes']):
            guard(OUT,1<<28)
            p=Path(read(SNAP)[t]['path'])
            info=cfg['inputs'][t]
            check(sha(p)==info['sha256'],'archive '+t)
            meta=read(M.parent/'02_标准化数据'/t/V/'manifest.json')
            out=OUT/(t+'.json')
            if not out.exists():
                with zipfile.ZipFile(p) as z:
                    check(len(z.infolist())==1,'member count')
                    member=z.infolist()[0]
                    with z.open(member) as f:
                        parts=count(binary,cfg['typed'][t],len(meta['files'])>1,f)
                        check(f.tell()==member.file_size,'incomplete zip')
                check(sha(p)==info['sha256'] and sha(binary)==compiler['binary'],'input changed')
                save_new(out,dict(binding=binding,zip=info['sha256'],crc=member.CRC,parts=parts))
            a=read(out)
            check(a['binding']==binding and a['zip']==info['sha256'] and len(a['parts'])==len(meta['files'])
                and sum(part['rows'] for part in a['parts'].values())==info['rows'],'partitions')
            refs[t]=sha(out)
            print(t,len(a['parts']),info['rows'],flush=True)
        if not tables:print(save_new(OUT/'全表.json',dict(binding=binding,files=refs,eligible=False)))

if __name__=='__main__':
    with external_output_lock(M/'原件精度.lock'):run(sys.argv[1:])
