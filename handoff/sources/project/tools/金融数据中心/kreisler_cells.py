"""Separate row/column parser for the three Kreisler comparative statements."""
from html.parser import HTMLParser
import re


class Tables(HTMLParser):
    def __init__(self):
        super().__init__()
        self.tables = []
        self.cell = None

    def handle_starttag(self, tag, attrs):
        if tag == 'table':
            self.tables.append([])
        if tag == 'tr':
            self.tables[-1].append([])
        if tag == 'td':
            self.cell = []
        if tag == 'br' and self.cell is not None:
            self.cell.append('|')

    def handle_data(self, data):
        if self.cell is not None:
            self.cell.append(data)

    def handle_endtag(self, tag):
        if tag == 'td' and self.cell is not None:
            value = ' '.join(''.join(self.cell).split())
            if value.strip('| '):
                self.tables[-1][-1].append(value)
            self.cell = None


def amount(text):
    if text == '—':
        return 0
    if not re.fullmatch(r'\(?\d{1,3}(?:,\d{3})+',text):
        raise ValueError('ambiguous monetary cell')
    return int(text.replace('(','-').replace(',',''))


def extract(path, year):
    parser = Tables()
    parser.feed(path.read_bytes().decode('utf8','replace'))
    parser.close()
    matches = []
    for t in parser.tables:
        rows = [r for r in t if r]
        for i, row in enumerate(rows):
            if row[0].rstrip(',')=='Three Months Ended December 31' and [x.rstrip('|') for x in row[1:]]==[str(year),str(year-1)]:
                matches.append(rows[i+1:i+7])
    if len(matches)!=1:
        raise ValueError('ambiguous period')
    block = matches[0]
    income, costs = block[:2]
    if income[0]!='Revenues' or income[1::2]!=['$','$'] or not costs[0].startswith('Cost of goods sold'):
        raise ValueError('statement labels')
    if year==2003:
        if 'environmental remediation' not in costs[0] or len(costs)!=4 or costs[-1].replace(' ','')!='|)':
            raise ValueError('expected multi-line cost disclosure')
        cost, recoveries = zip(*(cell.split('|') for cell in costs[1:3]), strict=True)
        cost = [s.strip() for s in cost]
        recoveries = [s.strip() for s in recoveries]
    else:
        cost = costs[1:]
        recoveries = ['—','—']
    if year==2002:
        provision = block.pop(2)
        if 'environmental remediation' not in provision[0] or provision[2]!=')':
            raise ValueError('expected separate disclosure')
        recoveries = [provision[1],provision[-1]]
    expenses, subtotal, operating = block[2:5]
    if not expenses[0].startswith('Selling, general') or 'from operations' not in operating[0]:
        raise ValueError('expense labels')
    pnl = [s for s in operating[1:] if s!=')']
    result = []
    for rev, c, adj, sg, total, op in zip(income[2::2],cost,recoveries,expenses[1:],subtotal,pnl,strict=True):
        r,c,a,s,t,o = map(amount,[rev,c,adj,sg,total,op])
        if c+a+s!=t or r-t!=o:
            raise ValueError('expense or operating reconciliation')
        result.append(dict(revenue=r, cor=c, gp=r-c, opex=a+s, opinc=o))
    return result
