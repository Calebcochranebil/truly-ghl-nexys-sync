# C3 writer: create call-stage cards + 2,376 contact owner changes. Safe to re-run (state file + live pipeline check).
import os,sys,json,time,csv,threading,datetime,urllib.request,urllib.error,collections,socket
T=os.environ["GHL_API_TOKEN"]; LOC="UnRg5aucXmJAUcbB3WWh"; PID="YY0ImciSQ8wSPRuu9qLi"; DT="1AiOekPG0iPBoUBvuzvU"
B=os.path.dirname(os.path.abspath(__file__))+'/'; P=B
RATE=float(os.environ.get("C3_RATE","7.5")); FLOOR=int(os.environ.get("C3_DAILY_FLOOR","20000")); THREADS=4
LOG=open(B+'run.log','a'); WR=open(B+'data/c3_writes_run.jsonl','a')
MAXSEC=int(os.environ.get('C3_MAX_SECONDS','19200')); T_START=time.time()
lk=threading.Lock()
def now(): return datetime.datetime.now().strftime("%H:%M:%S")
def L(s):
    with lk: LOG.write(f"- {now()} MT {s}\n"); LOG.flush(); print(s,flush=True)
# ---- rate limiter + header tracking
errs=collections.deque(maxlen=300); STOP=[False]
H={"daily":None,"reset_ms":None,"burst":None,"t":0}
bucket_lk=threading.Lock(); nxt=[time.time()]
def throttle():
    with bucket_lk:
        t=time.time(); w=nxt[0]-t
        nxt[0]=max(t,nxt[0])+1.0/RATE
    if w>0: time.sleep(w)
    d=H["daily"]
    if d is not None and d<FLOOR and not STOP[0]:
        STOP[0]=True; L(f"PAUSE daily remaining {d} < floor {FLOOR}; stopping this run, the hourly cron resumes after the quota resets")
    if time.time()-T_START>MAXSEC and not STOP[0]:
        STOP[0]=True; L("TIME LIMIT reached; stopping gracefully before the 6-hour job limit")
    if H["burst"] is not None and H["burst"]<10: time.sleep(2)
def req(method,path,body=None,q=""):
    for t in range(6):
        if STOP[0]: return {"_err":"stopped"}
        throttle()
        try:
            r=urllib.request.Request("https://services.leadconnectorhq.com"+path+q,method=method,data=(json.dumps(body).encode() if body is not None else None),
               headers={"Authorization":"Bearer "+T,"Version":"2021-07-28","Content-Type":"application/json","Accept":"application/json","User-Agent":"truly-ghl-sync-c3/1.0"})
            resp=urllib.request.urlopen(r,timeout=60)
            h=resp.headers
            try:
                H["daily"]=int(h.get("x-ratelimit-daily-remaining")); H["reset_ms"]=int(h.get("x-ratelimit-daily-reset")); H["burst"]=int(h.get("x-ratelimit-remaining"))
            except Exception: pass
            errs.append(0); return json.load(resp)
        except urllib.error.HTTPError as e:
            b=e.read().decode()[:400]
            if e.code==429: time.sleep(5*(t+1)); continue
            if e.code in (500,502,503,504,520,522,524): errs.append(1); time.sleep(3); return {"_err":e.code,"_body":b,"_retryable":True}
            errs.append(1); return {"_err":e.code,"_body":b}
        except (socket.timeout,TimeoutError,urllib.error.URLError,ConnectionError) as e:
            errs.append(1); return {"_err":"timeout","_body":type(e).__name__,"_retryable":True}
    return {"_err":"429-exhausted","_retryable":True}
# ---- data
plan=json.load(open(P+'data/c3_plan_slim.json')); cards=plan['cards']
oc={o['contactId']:o for o in plan['contactOwnerChanges']}
names={}
for l in open(os.environ.get('C3_NAMES','/tmp/contact_names.jsonl')):
    x=json.loads(l); names[x['id']]=x['n']
SF=P+'data/c3_state.json'
state=json.load(open(SF)) if os.path.exists(SF) else {"opp":{},"own":{}}
def save():
    with lk:
        snap={"opp":dict(state['opp']),"own":dict(state['own'])}
        json.dump(snap,open(SF+'.tmp','w')); os.replace(SF+'.tmp',SF)
newcsv=not os.path.exists(B+'data/c3_owner_changes_applied.csv')
OCF=open(B+'data/c3_owner_changes_applied.csv','a',newline=''); ocw=csv.writer(OCF)
if newcsv: ocw.writerow(['contact_id','old_owner_id','old_owner','new_owner_id','new_owner','has_card','time_mt']); OCF.flush()
# live pipeline contacts
L(f"START C3 writer pid {os.getpid()}: {len(cards)} cards, {len(oc)} owner changes, rate {RATE}/s, daily floor {FLOOR}")
live=set(); page=1
while True:
    r=req("GET","/opportunities/search",q=f"?location_id={LOC}&pipeline_id={PID}&status=all&limit=100&page={page}")
    if '_err' in r: L(f"NOTE live pipeline read stopped at page {page} ({r.get('_err')}); relying on state file for the rest"); break
    o=r.get('opportunities',[]); live|={x['contactId'] for x in o}
    if len(o)<100: break
    page+=1
L(f"live Truly Pipeline contacts at start: {len(live)}; state opps {len(state['opp'])}, owner changes done {len(state['own'])}; daily remaining {H['daily']}")
cnt=collections.Counter()
def existing_opp(cid):
    r=req("GET","/opportunities/search",q=f"?location_id={LOC}&pipeline_id={PID}&contact_id={cid}&status=all&limit=5")
    if '_err' in r: return None
    o=r.get('opportunities') or []
    return o[0]['id'] if o else ""
def change_owner(cid,o):
    if cid in state['own']: return True
    cur=req("GET",f"/contacts/{cid}")
    if '_err' in cur: L(f"FAIL read contact {cid}: {cur}"); cnt['fail']+=1; return False
    old=cur['contact'].get('assignedTo')
    if old==o['to']: state['own'][cid]=1; return True
    if old!=o['from']: L(f"SKIP owner change {cid}: owner now {old}, expected {o['from']}"); cnt['own_skip']+=1; state['own'][cid]=1; return True
    for t in range(3):
        r=req("PUT",f"/contacts/{cid}",{"assignedTo":o['to']})
        if '_err' not in r: break
        if not r.get('_retryable'): break
    if '_err' in r: L(f"FAIL owner change {cid}: {r}"); cnt['fail']+=1; return False
    with lk: ocw.writerow([cid,old,'oaktree Darin Judis' if old=='zGK0ZnmmA84GkEK0wvnp' else 'deleted user',o['to'],o['to'],o['hasCard'],now()]); OCF.flush()
    state['own'][cid]=1; cnt['owner_changed']+=1; return True
def do_card(c):
    cid=c['contactId']
    if STOP[0]: return
    if cid in oc and not change_owner(cid,oc[cid]): return
    if cid in state['opp'] or cid in live: cnt['skip_existing']+=1; return
    own=c['owner']
    if own==DT: own=None
    nm=(names.get(cid) or '').strip() or 'Contact'
    body={"locationId":LOC,"pipelineId":PID,"pipelineStageId":c['stageId'],"contactId":cid,"name":nm,"status":"open"}
    if own: body["assignedTo"]=own
    for t in range(4):
        r=req("POST","/opportunities/",body)
        if '_err' not in r: break
        if r.get('_retryable') or r.get('_err')==400:
            ex=existing_opp(cid)
            if ex: state['opp'][cid]=ex; cnt['found_after_error']+=1; return
            if r.get('_err')==400 and 'uplicate' not in str(r.get('_body')): break
            continue
        break
    if '_err' in r and r.get('_err')=='stopped': return
    if '_err' in r: L(f"FAIL create opp {cid} stage {c['stage']}: {str(r)[:300]}"); cnt['fail']+=1; return
    oid=r.get('opportunity',{}).get('id')
    state['opp'][cid]=oid; cnt['created']+=1; cnt['st_'+c['stage']]+=1
    with lk: WR.write(json.dumps({"c":cid,"o":oid,"s":c['stage'],"a":own,"t":now()})+"\n")
# owner changes for contacts without a card (none expected)
for cid,o in oc.items():
    if not o.get('hasCard'): change_owner(cid,o)
todo=[c for c in cards if c['contactId'] not in state['opp'] or (c['contactId'] in oc and c['contactId'] not in state['own'])]
todo.sort(key=lambda c: c['contactId'] not in oc)
LIM=int(os.environ.get("C3_LIMIT","0"))
if LIM: todo=todo[:LIM]
L(f"to process: {len(todo)}")
import queue
qq=queue.Queue()
for c in todo: qq.put(c)
t0=time.time(); done=[0]
def worker():
    while not STOP[0]:
        try: c=qq.get_nowait()
        except queue.Empty: return
        try: do_card(c)
        except Exception as e: L(f"FAIL exception {c['contactId']}: {type(e).__name__} {e}"); cnt['fail']+=1
        with lk: done[0]+=1
ths=[threading.Thread(target=worker,daemon=True) for _ in range(THREADS)]
for th in ths: th.start()
last=time.time()
while any(th.is_alive() for th in ths):
    time.sleep(5)
    if len(errs)>=200 and sum(errs)/len(errs)>0.10:
        STOP[0]=True; L(f"STOP: error rate {sum(errs)}/{len(errs)} in recent requests"); break
    if cnt['fail']>=50 and cnt['fail']>0.02*max(1,done[0]): STOP[0]=True; L(f"STOP: {cnt['fail']} failures"); break
    if time.time()-last>=120:
        save(); last=time.time(); el=time.time()-t0; rate=done[0]/el if el else 0
        eta=(len(todo)-done[0])/rate if rate else 0
        L(f"PROGRESS {done[0]}/{len(todo)} processed, {dict(cnt)}, {rate:.2f} cards/s, ETA {datetime.datetime.fromtimestamp(time.time()+eta).strftime('%a %I:%M %p')} MT, daily remaining {H['daily']}")
for th in ths: th.join(timeout=120)
save()
L(f"END {'STOPPED' if STOP[0] else 'DONE'}: processed {done[0]}/{len(todo)}; {dict(cnt)}; daily remaining {H['daily']}")
