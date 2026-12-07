# Region assignment: state -> timezone -> phone area code -> Funded State (custom field, last fallback). Output: {contact_id: 'region:west'|'region:east'}
import json,sys,collections,phonenumbers
from phonenumbers import geocoder
sys.path.insert(0,__import__('os').path.dirname(__import__('os').path.abspath(__file__)))
from analyze_consts import ST,ABBR
WEST={'WA','OR','CA','NV','ID','MT','WY','UT','CO','AZ','NM','AK','HI','BC','AB'}
PROV={'BRITISH COLUMBIA':'BC','ALBERTA':'AB','SASKATCHEWAN':'SK','MANITOBA':'MB','ONTARIO':'ON','QUEBEC':'QC','QUÉBEC':'QC','NEW BRUNSWICK':'NB','NOVA SCOTIA':'NS','PRINCE EDWARD ISLAND':'PE','NEWFOUNDLAND AND LABRADOR':'NL','NEWFOUNDLAND':'NL','YUKON':'YT','NORTHWEST TERRITORIES':'NT','NUNAVUT':'NU'}
PABBR=set(PROV.values())
EASTOK=ABBR|PABBR   # all US states + DC + PR + Canada
WTZ={'US/Mountain','US/Arizona','US/Pacific','US/Alaska','US/Hawaii','America/Boise','America/Denver','America/Phoenix','America/Los_Angeles','America/Anchorage','America/Juneau','America/Vancouver','America/Edmonton','Pacific/Honolulu','Canada/Pacific','Canada/Mountain','America/Sitka','America/Nome'}
def norm(s,country=None):
    if not s: return None
    u=s.strip().upper().rstrip('.')
    if u in ABBR or u in PABBR:
        if u=='CA' and (country or '').upper()=='CA': return 'CA'  # 'CA' state = California
        return u
    return ST.get(u) or PROV.get(u)
ACC={}
def ac_state(ac):
    if ac in ACC: return ACC[ac]
    try: desc=geocoder.description_for_number(phonenumbers.parse('+1'+ac+'2345678'),'en')
    except Exception: desc=''
    st=None; u=(desc or '').upper()
    if u in ST: st=ST[u]
    elif u in PROV: st=PROV[u]
    elif ', ' in u and u.split(', ')[-1] in ABBR: st=u.split(', ')[-1]
    ACC[ac]=st; return st
def reg(st): return None if not st else ('region:west' if st in WEST else 'region:east')
def region(r):
    s=norm(r.get('st'),r.get('country'))
    if s: return reg(s),'state'
    if r.get('tz'): return ('region:west' if r['tz'] in WTZ else 'region:east'),'tz'
    if r.get('ac'):
        a=ac_state(r['ac'])
        if a: return reg(a),'areacode'
    f=norm(r.get('fs')) if r.get('fs') else None
    if f: return reg(f),'funded_state'
    return None,'none'
if __name__=='__main__':
    src=sys.argv[1] if len(sys.argv)>1 else 'rows_fresh.json'
    d=json.load(open(src))
    plan={}; C=collections.Counter(); M=collections.Counter(); already=collections.Counter(); conflict=0
    for g,rows in d.items():
        for r in rows:
            rg,m=region(r); C[(g,rg)]+=1; M[m]+=1
            at=r.get('alltags') or []
            if 'region:west' in at or 'region:east' in at: already[g]+=1
            if rg:
                if r['id'] in plan and plan[r['id']]!=rg: conflict+=1
                plan[r['id']]=rg
    for g in d:
        print(g,'west',C[(g,'region:west')],'east',C[(g,'region:east')],'neither',C[(g,None)],'already_region_tagged',already[g])
    print('unique contacts to tag',len(plan),collections.Counter(plan.values()),'conflicts',conflict,'methods',dict(M))
    json.dump(plan,open('plan.json','w'))
