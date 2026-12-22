"""Read the author workbook with standard-library OOXML;no Excel dependency."""
from pathlib import Path
import zipfile,xml.etree.ElementTree as ET,json
ROOT=Path(__file__).resolve().parent
N={'s':'http://schemas.openxmlformats.org/spreadsheetml/2006/main'}
def main():
 with zipfile.ZipFile(ROOT/'sources/jkp/src/jkp/data/resources/factor_details.xlsx') as z:
  strings=[''.join(t.itertext()) for t in ET.fromstring(z.read('xl/sharedStrings.xml')).findall('s:si',N)]
  rows=[]
  for row in ET.fromstring(z.read('xl/worksheets/sheet1.xml')).findall('.//s:sheetData/s:row',N):
   vals={}
   for c in row:
    v=c.find('s:v',N);value=v.text if v is not None else '';vals[''.join(x for x in c.attrib['r'] if x.isalpha())]=strings[int(value)] if c.attrib.get('t')=='s' else value
   rows.append(vals)
  header=rows[0];out=[{header[k]:v for k,v in r.items() if k in header} for r in rows[1:]]
  assert len(out)==255 and len({x['abr_jkp'] for x in out if x.get('abr_jkp')})==153
  (ROOT/'jkp_factor_details_extracted.json').write_text(json.dumps(out,ensure_ascii=False,indent=2))
if __name__=='__main__':main()
