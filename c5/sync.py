#!/usr/bin/env python3
"""C5: hourly Nexys -> GHL sync for Truly Pipeline (YY0ImciSQ8wSPRuu9qLi).

DRY_RUN is ON unless the env var DRY_RUN is exactly "0". In dry-run mode the script makes GET/search calls only,
counts what it WOULD write, and does not save state. Secrets come from env (GHL_API_TOKEN, NEXYS_API_KEY, WAVV_API_KEY)
and are never printed. Nexys is GET only. Only ids, loan numbers, statuses and dates are kept in state; names/phones
are used in memory only for matching and card titles; SSN/DOB are never requested or kept.
"""
import os, sys, json, time, re, datetime as dt, collections, urllib.request, urllib.error, urllib.parse, socket, hashlib
socket.setdefaulttimeout(90)
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DRY = os.environ.get("DRY_RUN", "1").strip() != "0"
DARIN_MODE = os.environ.get("DARIN_MODE", "roundrobin")          # follower | roundrobin (see C5-DRYRUN.md)
MAX_WRITES = int(os.environ.get("C5_MAX_WRITES", "600"))
DAILY_FLOOR = int(os.environ.get("C5_DAILY_FLOOR", "20000"))
STALE_DAYS = int(os.environ.get("C5_STALE_DAYS", "7"))
INTERESTED_DAYS = int(os.environ.get("C5_INTERESTED_DAYS", "2"))
ATTEMPT_DAYS = int(os.environ.get("C5_ATTEMPT_DAYS", "2"))
CATCHUP_DAYS = int(os.environ.get("C5_CATCHUP_DAYS", "7"))
BASELINE_SUPPRESS = os.environ.get("C5_BASELINE_SUPPRESS", "1") != "0"
STATE_F = os.path.join(ROOT, "data", "c5_state.json"); SEED_F = os.path.join(ROOT, "data", "c5_seed.json")
OUT_D = os.path.join(ROOT, "out"); os.makedirs(OUT_D, exist_ok=True)

LOC = "UnRg5aucXmJAUcbB3WWh"; CO = "9fpVag16WeGGonCISl2Y"; PID = "YY0ImciSQ8wSPRuu9qLi"
D1 = "1AiOekPG0iPBoUBvuzvU"; D2 = "zGK0ZnmmA84GkEK0wvnp"            # Darin: trulyinvestorcap / oaktree logins
REPS = ["LHFxZBvg1CIKDMR7XSlW", "jUew8uxxfC9r6JFZHfIu", "liQ66vFlK07Bz1829Y5V", "BB6gXQ4r9xkrFtg7M4lD",
        "3MWvdes1L1KKYymobtFS", "KgJIeoxes6CJMF8KY3hM", "v6yBpN67EjOZ54fTQ1n0", "HKLhlgJb4StATjGq8JdW"]
STG = {"New Lead": "41474241-2c0e-45ee-8e97-853eb91c737a", "Emailed / Not Called": "5d6ca389-5f5c-4467-90e7-4311db6844ea", "Attempting Contact": "5fbd3832-b942-41f0-95cb-a833b789bc11",
       "Connected / Interested": "83ed2531-cb2d-499c-9522-98658b4a76f1", "Callback": "21a2fd04-d888-4195-8493-d53323af6513",
       "Nurture / Not Interested": "a7a7c14f-5778-4440-9778-a386c1bbac98", "Dead: Bad # / DNC": "936ec7bf-6666-415a-8f77-d8fd3b85fdca",
       "Active Loan": "1ca50ce9-e337-4ca7-b308-f809c0849b1e", "Funded": "d2a9f8a7-d3f3-4b5e-a748-b8dd259b7ddb",
       "Lost Loan": "f16b09f2-e031-4ce9-90e8-9eca82a4671d"}
SNAME = {v: k for k, v in STG.items()}
SYNC_STAGES = {"Active Loan", "Funded", "Lost Loan"}
REP_STAGES = set(STG) - SYNC_STAGES
OSTAT = {"Active Loan": "open", "Funded": "won", "Lost Loan": "lost"}
CF = {"level": "jXKjl3GUE7AEtrNIvZXD", "status": "oTHqpsoedNJXN0XlR2kr", "loans": "n2CJ9yLn0NLBmptQUrKM", "ae": "Xz2HpeeNpXNYsAy6y385",
      "funded": "LyBaJIowIhts1qx93snY", "method": "doUOXGvr4tuZyywtuczJ", "synced": "RwikCTyCv3H0wardDOF9"}
OF = {"loans": "12nXU7r6fOUER14gPSdk", "raw": "82emq4Gxk0TmnAFoNTEZ", "broker": "1Munk6qJBcqpr6xr7uu4"}
LVL = {"doing_business": "Doing Business", "prequal": "Prequal", "funded_12m": "Funded", "lost_12m": "Lost"}
LTAG = {"doing_business": "nexys-loan-doing-business", "prequal": "nexys-loan-prequal", "funded_12m": "nexys-loan-funded", "lost_12m": "nexys-loan-lost"}
BTAG = "nexys-loan-broker"
STAGE_OF = {"doing_business": "Active Loan", "prequal": "Active Loan", "funded_12m": "Funded", "lost_12m": "Lost Loan"}
RANK = {"doing_business": 4, "prequal": 3, "funded_12m": 2, "lost_12m": 1}
LV = set(RANK)
ACTIVE_DB = {'appSigned', 'inTakeReview', 'loanSetupOnHold', 'submitted', 'underwriterReview', 'approved', 'reSubmitted',
             'clearToClose', 'readyForDocs', 'docsOut', 'restructureRelease'}
PREQ = {'prequal', 'application'}; LOST = {'withdrawn', 'declined', 'suspended'}
NA = {"Voice Message", "No Answer"}                                    # a "try" (voicemail counts), same as C3
FUNDED_REM = [(14, "remind-funded-2wk"), (90, "remind-funded-90"), (180, "remind-funded-180"), (365, "remind-funded-365")]
ALIAS = {"olivia ingrisano": "olivia ingisano", "mike meyers": "michael meyers", "armando cota jr": "armando cota", "sophia scarr": "sophia carr"}
KEEP = ["loanNumber", "loanStatus", "accountExecutiveName", "creatorName", "creatorPhone", "broker", "brokerName", "brokerCompany",
        "borrowerFirstName", "borrowerLastName", "entityTitle", "proposedLoanAmount", "applicationDate", "asOf", "closingDate"]

NOW = dt.datetime.now(dt.timezone.utc); TODAY = dt.datetime.now().date()   # TZ=America/Denver in the workflow
RUN_ISO = NOW.strftime("%Y-%m-%dT%H:%M:%S.000Z")
CNT = collections.Counter(); MOVES = collections.Counter(); STATUS = collections.Counter(); TAGADD = collections.Counter()
TAGDEL = collections.Counter(); NOTES = collections.Counter(); OVERW = []; READS = collections.Counter(); WRITES = collections.Counter()
H = {"daily": None, "burst": None}; STOP = [False]; AUDIT = []; LAST_STATUS = None; WAVV_PLAN = []

def log(s): print(s, flush=True)
def iso(s):
    if not s: return None
    try: return dt.datetime.fromisoformat(str(s).replace("Z", "+00:00"))
    except Exception: return None
def pdate(s):
    try: return dt.datetime.strptime((s or "")[:10], "%Y-%m-%d").date()
    except Exception: return None
def norm(s): return re.sub(r'\s+', ' ', (s or '').strip().lower())
def e164(p):
    g = re.sub(r'\D', '', p or '')
    if len(g) == 11 and g[0] == '1': g = g[1:]
    return '+1' + g if len(g) == 10 else None

# ---------------- HTTP ----------------
def _http(url, method="GET", body=None, headers=None, tries=6):
    data = json.dumps(body).encode() if body is not None else None
    for t in range(tries):
        try:
            r = urllib.request.Request(url, method=method, data=data, headers=headers or {})
            resp = urllib.request.urlopen(r, timeout=90)
            h = resp.headers
            if "leadconnectorhq" in url:
                try: H["daily"] = int(h.get("x-ratelimit-daily-remaining")); H["burst"] = int(h.get("x-ratelimit-remaining"))
                except Exception: pass
            global LAST_STATUS
            LAST_STATUS = resp.status
            return json.load(resp)
        except urllib.error.HTTPError as e:
            LAST_STATUS = e.code
            b = e.read().decode(errors="replace")[:300]
            if e.code == 429 or e.code >= 500: READS[f"retry_{e.code}"] += 1; time.sleep(min(60, 3 * (t + 1))); continue
            return {"_err": e.code, "_body": b}
        except Exception as e:
            time.sleep(min(60, 2 * (t + 1)))
    return {"_err": "retries-exhausted"}

def ghl_headers():
    return {"Authorization": "Bearer " + os.environ["GHL_API_TOKEN"], "Version": "2021-07-28", "Content-Type": "application/json",
            "Accept": "application/json", "User-Agent": "truly-ghl-nexys-sync-c5/1.0"}
def gread(method, path, body=None, q=""):
    READS["ghl"] += 1; time.sleep(0.13)
    if READS["ghl"] % 200 == 0: log(f"  ... {READS['ghl']} GHL reads ({path.split('?')[0][:30]})")
    if H["burst"] is not None and H["burst"] < 10: time.sleep(2)
    return _http("https://services.leadconnectorhq.com" + path + q, method, body, ghl_headers())
def gwrite(kind, method, path, body=None):
    """All GHL writes go through here. Dry run: count only."""
    WRITES[kind] += 1
    def _audit(res):
        red = {k: v for k, v in (body or {}).items() if k not in ("name", "firstName", "lastName", "phone", "email", "companyName")}
        AUDIT.append({"kind": kind, "method": method, "path": path, "body": red, "ok": "_err" not in res and not res.get("_dry")})
        return res
    if DRY: return {"_dry": True}
    if STOP[0]: NOTES["write skipped: cap/floor reached"] += 1; return {"_err": "stopped"}
    if sum(WRITES.values()) > MAX_WRITES or (H["daily"] is not None and H["daily"] < DAILY_FLOOR):
        STOP[0] = True; NOTES["write skipped: cap/floor reached"] += 1; return {"_err": "stopped"}
    time.sleep(0.15)
    r = _http("https://services.leadconnectorhq.com" + path, method, body, ghl_headers(), tries=4)
    if "_err" in r: NOTES[f"write error {kind} {r['_err']}"] += 1
    return _audit(r)

# ---------------- state ----------------
def load_state():
    f = STATE_F if os.path.exists(STATE_F) else SEED_F
    s = json.load(open(f)); s.setdefault("sent", {}); s.setdefault("overwrites", []); s.setdefault("baselined", False)
    return s, f
def save_state(s):
    s["lastRun"] = RUN_ISO; s["overwrites"] = s["overwrites"][-500:]
    json.dump(s, open(STATE_F + ".tmp", "w"), separators=(",", ":"), sort_keys=True); os.replace(STATE_F + ".tmp", STATE_F)

# ---------------- Nexys (GET only) ----------------
def fetch_nexys():
    K = os.environ["NEXYS_API_KEY"]; out = []; skip = 0
    while True:
        d = _http(f"https://api.trulyinvestorcapital.nexys.com/loan/pipeline?skip={skip}&count=50", "GET", None, {"Authorization": K}, tries=5)
        READS["nexys"] += 1
        if "_err" in d: raise SystemExit(f"Nexys fetch failed at skip={skip}: {d.get('_err')}")
        rows = d.get("data") or []
        for x in rows: out.append({k: x.get(k) for k in KEEP})        # SSN/DOB etc. never kept
        skip += 50
        if not rows or skip >= (d.get("total") or 0): break
        time.sleep(0.3)
    return out

def classify(x):
    st = x['loanStatus']
    if st in ACTIVE_DB: return 'doing_business'
    if st in PREQ: return 'prequal'
    if st == 'funded':
        cd = pdate(x['closingDate'])
        return 'funded_12m' if cd and (TODAY - cd).days <= 365 else 'funded_old'
    if st in LOST:
        ao = dt.datetime.fromtimestamp(int(x['asOf']) / 1000).date() if str(x.get('asOf') or '').isdigit() else None
        return 'lost_12m' if ao and (TODAY - ao).days <= 365 else 'lost_old'
    return 'other'

TEST = re.compile(r'\btest\w*\b|accountexecutive|\bsample\b', re.I)
JUNK = re.compile(r'\b(tbd|test|client|broker|unknown|na|n/a|sample)\b|\d', re.I)
def good_name(f, l):
    f = (f or '').strip(); l = (l or '').strip()
    return len(f) >= 2 and len(l) >= 2 and not JUNK.search(f + ' ' + l)

# ---------------- main ----------------
def main():
    for k in ("GHL_API_TOKEN", "NEXYS_API_KEY", "WAVV_API_KEY"):
        if not os.environ.get(k): raise SystemExit(f"missing env {k}")
    S, src = load_state()
    log(f"C5 sync start {RUN_ISO} DRY_RUN={'1' if DRY else '0'} state={os.path.basename(src)} darin_mode={DARIN_MODE}")
    first_run = src == SEED_F

    # pipeline sanity: stage ids must match
    pl = gread("GET", "/opportunities/pipelines", q=f"?locationId={LOC}")
    p = next((x for x in pl.get("pipelines", []) if x["id"] == PID), None)
    if not p or {s["id"] for s in p["stages"]} != set(STG.values()): raise SystemExit("pipeline stages differ from config; stopping")

    # users
    us = gread("GET", "/users/search", q=f"?companyId={CO}&locationId={LOC}&limit=100&skip=0").get("users", [])
    umap = {}; staff = set(); uids = set()
    for u in us:
        n = norm(u.get("name") or f"{u.get('firstName','')} {u.get('lastName','')}"); uids.add(u["id"])
        if n in umap and 'trulyinvestorcap' not in (u.get('email') or '').lower(): pass
        else: umap[n] = u["id"]
        for k in ("phone", "lcPhone"):
            e = e164(u.get(k))
            if e: staff.add(e)
    def resolve_owner(x):
        if TEST.search(' '.join(str(x.get(k) or '') for k in ('accountExecutiveName', 'creatorName', 'borrowerFirstName', 'borrowerLastName', 'entityTitle', 'brokerName'))):
            return None, 'test-looking'
        n = norm(x['accountExecutiveName']); n = ALIAS.get(n, n)
        if n and n in umap: return umap[n], 'AE'
        if not n:
            c = norm(x['creatorName']); c = ALIAS.get(c, c)
            if c in umap: return umap[c], 'creator'
            return None, 'blank AE, creator not a GHL user'
        return None, 'AE has no GHL login'

    # ---- 1. Nexys
    NX = fetch_nexys(); log(f"nexys loans {len(NX)}")
    byln = {}
    for x in NX:
        x['level'] = classify(x); x['own'], x['ownSrc'] = resolve_owner(x); byln[str(x['loanNumber'])] = x
    L = S["loans"]; S["_prev"] = {k: dict(v) for k, v in L.items()}
    changed = set(); new_lost = set(); prev_status = {}
    for ln, x in byln.items():
        old = L.get(ln)
        sig = (x['loanStatus'], str(x.get('asOf') or ''))
        if old is None or (old['s'], old['a']) != sig:
            changed.add(ln); prev_status[ln] = old['s'] if old else None
            if x['loanStatus'] in LOST and (not old or old['s'] not in LOST): new_lost.add(ln)
    CNT["nexys_loans_changed_since_last_state"] = len(changed)
    CNT["nexys_loans_new"] = sum(1 for ln in changed if ln not in L)

    # ---- 2. matching (saved link first; then broker phone/name, retail exact unique name; email/phone for retail once Nexys exposes it)
    to_match = [ln for ln, x in byln.items() if x['level'] in LV and not (L.get(ln) or {}).get('c') and
                (ln in changed or x['level'] in ('doing_business', 'funded_12m'))]
    CNT["loans_to_match"] = len(to_match); log(f"changed loans {len(changed)}, to match {len(to_match)}")
    def search_all(filters, cap=10):
        out = []; sa = None
        for _ in range(cap):
            b = {"locationId": LOC, "pageLimit": 100, "filters": filters}
            if sa: b["searchAfter"] = sa
            r = gread("POST", "/contacts/search", b)
            if "_err" in r: NOTES["contact search error"] += 1; return out
            cs = r.get("contacts", []); out += cs
            if len(cs) < 100 or not cs[-1].get("searchAfter"): break
            sa = cs[-1]["searchAfter"]
        return out
    def nm(c): return (norm(c.get('firstNameLowerCase')) + ' ' + norm(c.get('lastNameLowerCase'))).strip()
    links = {}; methods = {}; new_brokers = {}
    bro_loans = collections.defaultdict(list); ret_loans = []
    for ln in to_match:
        x = byln[ln]
        if x['broker']:
            b = str(x['broker'])
            if S["brokers"].get(b): links[ln] = S["brokers"][b]; methods[ln] = 'saved-broker-link'
            else: bro_loans[b].append(x)
        else: ret_loans.append(x)
    # brokers: creatorPhone (only when creator == broker and not a staff phone), then exact name
    bphone = {}
    for b, ls in bro_loans.items():
        for x in [y for y in NX if str(y['broker']) == b]:
            if norm(x['creatorName']) and norm(x['creatorName']) == norm(x['brokerName']):
                e = e164(x['creatorPhone'])
                if e and e not in staff: bphone[b] = e; break
    byphone = collections.defaultdict(list); pl_ = sorted(set(bphone.values()))
    for i in range(0, len(pl_), 20):
        for c in search_all([{"field": "phone", "operator": "contains_set", "value": pl_[i:i + 20]}]):
            e = e164(c.get('phone'))
            if e: byphone[e].append(c)
    bnames = sorted({norm(ls[0]['brokerName']) for ls in bro_loans.values() if norm(ls[0]['brokerName'])})
    byname = collections.defaultdict(list)
    for i in range(0, len(bnames), 15):
        for c in search_all([{"field": "contactName", "operator": "contains_set", "value": bnames[i:i + 15]}]): byname[nm(c)].append(c)
    for b, ls in bro_loans.items():
        name = norm(ls[0]['brokerName']); cid = None; m = None; ph = bphone.get(b)
        if ph and byphone.get(ph):
            cands = byphone[ph]
            if len(cands) == 1: cid, m = cands[0]['id'], 'broker-phone'
            else:
                nmc = [c for c in cands if nm(c) == name]
                if len(nmc) == 1: cid, m = nmc[0]['id'], 'broker-phone+name'
                else: m = 'ambiguous-phone'
        if not cid and m != 'ambiguous-phone':
            cands = byname.get(name, [])
            if len(cands) == 1: cid, m = cands[0]['id'], 'broker-name'
            elif len(cands) > 1:
                bp = [c for c in cands if 'type:broker-prospect' in (c.get('tags') or [])]
                if len(bp) == 1: cid, m = bp[0]['id'], 'broker-name(prospect-tag)'
                else: m = 'ambiguous-name'
            else: m = 'no-match'
        for x in ls:
            ln = str(x['loanNumber'])
            if cid: links[ln] = cid; methods[ln] = m
            elif m == 'no-match' and ph and good_name(*((x['brokerName'] or '').strip().split(' ', 1) + [''])[:2]) and x['own']:
                new_brokers.setdefault(b, {"phone": ph, "loans": []})["loans"].append(ln); methods[ln] = 'create-new'
            else: NOTES[f"unmatched loan ({m})"] += 1
        if cid: S["brokers"][b] = cid
    # retail: exact unique full-name match (C2 rule; email/phone not exposed by Nexys yet)
    rn = {}
    for x in ret_loans:
        f = (x['borrowerFirstName'] or '').strip().lower(); l = (x['borrowerLastName'] or '').strip().lower()
        rn[str(x['loanNumber'])] = f + ' ' + l if good_name(f, l) else None
    names = sorted({v for v in rn.values() if v}); rby = collections.defaultdict(list)
    for i in range(0, len(names), 15):
        for c in search_all([{"field": "contactName", "operator": "contains_set", "value": names[i:i + 15]}]): rby[nm(c)].append(c)
    for ln, n in rn.items():
        if not n: NOTES["unmatched loan (junk or entity name)"] += 1; continue
        cands = rby.get(n, [])
        if len(cands) == 1: links[ln] = cands[0]['id']; methods[ln] = 'retail-name-unique'
        else: NOTES[f"unmatched loan ({'ambiguous-name' if cands else 'no-match'})"] += 1
    CNT["loans_newly_matched"] = len(links)
    CNT["match_methods"] = dict(collections.Counter(methods.values()))

    # create new broker contacts (C2 rule: brokers with a Nexys phone only; never retail, never name-only)
    for b, nb in new_brokers.items():
        x = byln[nb["loans"][0]]
        r = gread("POST", "/contacts/search", {"locationId": LOC, "pageLimit": 5, "filters": [{"field": "phone", "operator": "eq", "value": nb["phone"]}]})
        hits = r.get("contacts", []) if "_err" not in r else None
        if hits is None or len(hits) > 1: NOTES["new broker skipped (phone check)"] += 1; continue
        if hits: cid = hits[0]['id']
        else:
            name = ' '.join(w[:1].upper() + w[1:] for w in (x['brokerName'] or '').strip().lower().split())
            fn, _, lnm = name.partition(' ')
            owner = x['own'] if x['own'] not in (D1, D2) else None
            body = {"locationId": LOC, "firstName": fn, "lastName": lnm, "name": name, "phone": nb["phone"], "source": "Nexys sync"}
            if owner: body["assignedTo"] = owner
            if x.get('brokerCompany'): body["companyName"] = x['brokerCompany']
            CNT["contacts_created"] += 1
            cr = gwrite("contact-create", "POST", "/contacts/", body)
            cid = (cr.get("contact") or {}).get("id") if not DRY else f"NEW:{b}"
            if not cid: continue
        S["brokers"][b] = cid
        for ln in nb["loans"]: links[ln] = cid

    # update loan state + collect affected contacts
    affected = set()
    for ln, x in byln.items():
        old = L.get(ln) or {"c": None}
        c = old.get('c') or links.get(ln)
        newly = ln in links and not old.get('c')
        L[ln] = {"s": x['loanStatus'], "a": str(x.get('asOf') or ''), "c": c, **({"lostAt": old.get("lostAt")} if old.get("lostAt") else {})}
        if ln in new_lost: L[ln]["lostAt"] = TODAY.isoformat()
        if c and x['level'] in LV and (ln in changed or newly): affected.add(c)
    CNT["contacts_affected_by_loan_changes"] = len(affected); log(f"matched {len(links)}; affected contacts {len(affected)}; reads so far {dict(READS)}")
    loans_of = collections.defaultdict(list)
    for ln, v in L.items():
        if v.get('c') and ln in byln: loans_of[v['c']].append(byln[ln])

    def target(cid):
        ls = [x for x in loans_of[cid] if x['level'] in LV]
        kept = [x for x in ls if x['own']]
        if not kept: return None, ('no in-scope loans' if not ls else 'owner not resolvable (R1/R2) or test loan')
        best = sorted(kept, key=lambda x: (RANK[x['level']], int(x['asOf'] or 0)), reverse=True)[0]
        rec = sorted(kept, key=lambda x: ((x['applicationDate'] or '')[:10], int(x['asOf'] or 0)), reverse=True)[0]
        owner = rec['own']; darin = owner in (D1, D2)
        if darin: owner = REPS[int(hashlib.md5(cid.encode()).hexdigest(), 16) % 8] if DARIN_MODE == "roundrobin" else None
        try: amt = float(best['proposedLoanAmount']) if best['proposedLoanAmount'] not in (None, '') else None
        except Exception: amt = None
        return {"best": best, "level": best['level'], "stage": STAGE_OF[best['level']], "owner": owner, "darin": darin,
                "ae": (rec['accountExecutiveName'] or '').strip() or f"(blank; via loan creator)", "amount": amt,
                "loans": sorted({str(x['loanNumber']) for x in kept}, key=int), "broker": bool(best['broker']),
                "newPrequal": best['level'] == 'prequal' and (prev_status.get(str(best['loanNumber']), 'x') not in PREQ)}, None

    def opp_of(cid):
        r = gread("GET", "/opportunities/search", q=f"?location_id={LOC}&pipeline_id={PID}&contact_id={cid}&status=all&limit=5")
        o = r.get("opportunities") or []
        if len(o) > 1: NOTES["contact with >1 Truly Pipeline card (left alone)"] += 1
        return o[0] if o else None

    asserted = S["asserted"]
    def record_move(o, cid, frm, to, why):
        MOVES[(frm, to)] += 1
        a = asserted.get(cid)
        if frm in SYNC_STAGES or (a and a.get("st") in SYNC_STAGES and frm != a.get("st")):
            if a and frm != a.get("st") and to in SYNC_STAGES:
                OVERW.append({"cid": cid, "oid": o["id"] if o else None, "from": frm, "to": to, "why": why})
    def apply_opp(cid, t, o, contact, why):
        """Bring one contact's card to target t. Returns final stage."""
        title = ((contact.get("firstName") or "") + " " + (contact.get("lastName") or "")).strip() or contact.get("contactName") or "Nexys contact"
        b = t["best"]; bro = ' / '.join(filter(None, [b.get('brokerName'), b.get('brokerCompany')])) if b.get('broker') else ''
        ocf = [{"id": OF['loans'], "field_value": ", ".join(t['loans'])}, {"id": OF['raw'], "field_value": b.get('loanStatus') or ''}] + ([{"id": OF['broker'], "field_value": bro}] if bro else [])
        if o is None:
            body = {"locationId": LOC, "pipelineId": PID, "pipelineStageId": STG[t['stage']], "contactId": cid, "name": f"{title} - Nexys #{b['loanNumber']}",
                    "status": OSTAT[t['stage']], "customFields": ocf}
            if t['owner']: body["assignedTo"] = t['owner']
            if t['amount']: body["monetaryValue"] = t['amount']
            CNT["cards_created"] += 1; NOTES[f"card created in {t['stage']}"] += 1
            r = gwrite("opp-create", "POST", "/opportunities/", body)
            oid = (r.get("opportunity") or {}).get("id") if not DRY else "NEW"
            if t['darin']: CNT["darin_cases"] += 1; gwrite("opp-follower", "POST", f"/opportunities/{oid}/followers", {"followers": [D1]})
            asserted[cid] = {"o": oid, "st": t['stage'], "lvl": t['level']}
            return t['stage']
        cur = SNAME.get(o["pipelineStageId"], "?"); want = cur
        if t['level'] in ('doing_business', 'funded_12m'): want = t['stage']
        elif t['level'] == 'prequal':
            if cur in ('Funded', 'Lost Loan') or (cur in REP_STAGES and t['newPrequal']): want = 'Active Loan'
            elif cur in REP_STAGES: NOTES["prequal card left in rep stage (rep owns it)"] += 1
        elif t['level'] == 'lost_12m':
            if cur in ('Active Loan', 'Funded'): want = 'Lost Loan'
            elif cur in REP_STAGES: NOTES["lost loan, card left in rep stage (callable)"] += 1
        body = {}
        if want != cur: body["pipelineStageId"] = STG[want]; record_move(o, cid, cur, want, why)
        if want in SYNC_STAGES:
            st = OSTAT[want]
            if o.get("status") != st: body["status"] = st; STATUS[(o.get("status"), st)] += 1
            if t['amount'] and float(o.get("monetaryValue") or 0) != t['amount']: body["monetaryValue"] = t['amount']; CNT["value_changes"] += 1
            curown = o.get("assignedTo")
            if t['darin']:
                CNT["darin_cases"] += 1
                if DARIN_MODE == "roundrobin":
                    if (not curown) or curown in (D1, D2): body["assignedTo"] = t['owner']; CNT["owner_changes"] += 1; NOTES["Darin-AE card -> round-robin rep"] += 1
                    else: NOTES["Darin-AE card kept with current rep owner"] += 1
                elif curown in (D1, D2): body["assignedTo"] = None; CNT["owner_changes"] += 1; NOTES["Darin owned card -> unassigned"] += 1
                elif curown: NOTES["Darin-AE card kept with current rep owner (not reassigned)"] += 1
                if D1 not in (o.get("followers") or []): CNT["darin_follower_adds"] += 1; gwrite("opp-follower", "POST", f"/opportunities/{o['id']}/followers", {"followers": [D1]})
            elif t['owner'] and curown != t['owner'] and t['owner'] not in (D1, D2):
                body["assignedTo"] = t['owner']; CNT["owner_changes"] += 1
                if not curown: NOTES["owner change from unassigned"] += 1
            if body: body["customFields"] = ocf
        if body:
            CNT["cards_updated"] += 1
            gwrite("opp-update", "PUT", f"/opportunities/{o['id']}", body)
        if want in SYNC_STAGES: asserted[cid] = {"o": o["id"], "st": want, "lvl": t['level']}
        return want

    def apply_contact(cid, t, contact, final_stage):
        tags = set(contact.get("tags") or [])
        want = {LTAG[t['level']]} | ({BTAG} if t['broker'] else set())
        add = sorted(want - tags); rem = sorted((set(LTAG.values()) - want) & tags)
        if add:
            for tg in add: TAGADD[tg] += 1
            gwrite("tags-add", "POST", f"/contacts/{cid}/tags", {"tags": add})
        if rem:
            for tg in rem: TAGDEL[tg] += 1
            gwrite("tags-remove", "DELETE", f"/contacts/{cid}/tags", {"tags": rem})
        v = {"level": LVL[t['level']], "status": t['best']['loanStatus'] or '', "loans": ", ".join(t['loans']), "ae": t['ae'],
             "method": "saved link", "synced": TODAY.isoformat()}
        if t['level'] == 'funded_12m' and t['best'].get('closingDate'): v['funded'] = t['best']['closingDate'][:10]
        body = {"customFields": [{"id": CF[k], "field_value": x} for k, x in v.items()]}
        cown = contact.get("assignedTo")
        if final_stage in SYNC_STAGES:
            if t['darin']:
                if DARIN_MODE == "roundrobin":
                    if (not cown) or cown in (D1, D2): body["assignedTo"] = t['owner']; CNT["contact_owner_changes"] += 1
                elif cown in (D1, D2): body["assignedTo"] = None; CNT["contact_owner_changes"] += 1
                if D1 not in (contact.get("followers") or []): CNT["darin_follower_adds"] += 1; gwrite("contact-follower", "POST", f"/contacts/{cid}/followers", {"followers": [D1]})
            elif t['owner'] and cown != t['owner']: body["assignedTo"] = t['owner']; CNT["contact_owner_changes"] += 1
        gwrite("contact-update", "PUT", f"/contacts/{cid}", body)

    # ---- 3. affected contacts
    deferred = set()
    for cid in sorted(affected):
        if not DRY and (STOP[0] or sum(WRITES.values()) + 8 > MAX_WRITES): deferred.add(cid); continue
        t, why = target(cid)
        if not t: NOTES[f"affected contact skipped: {why}"] += 1; continue
        if cid.startswith("NEW:"):
            fake = {"tags": [], "firstName": "", "lastName": ""}
            fs = apply_opp(cid, t, None, fake, "new contact"); apply_contact(cid, t, fake, fs); continue
        c = gread("GET", f"/contacts/{cid}")
        if "_err" in c: NOTES["affected contact unreadable (deleted/merged?)"] += 1; continue
        contact = c.get("contact") or {}
        o = opp_of(cid)
        fs = apply_opp(cid, t, o, contact, "loan changed")
        apply_contact(cid, t, contact, fs)

    for ln, v in list(L.items()):
        if v.get("c") in deferred and ln in byln:                 # not processed this run: leave it "changed" for the next run
            if (S.get("_prev") or {}).get(ln): L[ln] = S["_prev"][ln]
            else: L[ln] = {"s": "?", "a": "", "c": v["c"]}
    CNT["contacts_deferred_by_write_cap"] = len(deferred)
    log(f"affected contacts done; reads {dict(READS)}")
    # ---- 4. re-assert sync-only stages (doing business, funded, and Lost Loan cards the sync placed)
    live = {}
    for sname in SYNC_STAGES:
        sa = None
        while True:
            q = f"?location_id={LOC}&pipeline_id={PID}&pipeline_stage_id={STG[sname]}&status=all&limit=100" + (f"&startAfter={sa[0]}&startAfterId={sa[1]}" if sa else "")
            r = gread("GET", "/opportunities/search", q=q)
            os_ = r.get("opportunities") or []
            for o in os_: live[o["contactId"]] = o
            m = r.get("meta") or {}
            if len(os_) < 100 or not m.get("startAfterId"): break
            sa = (m["startAfter"], m["startAfterId"])
    CNT["sync_stage_cards_live"] = len(live)
    for cid, a in list(asserted.items()):
        if cid in affected or cid.startswith("NEW:"): continue
        t, why = target(cid)
        if not t: continue
        if t['level'] not in ('doing_business', 'funded_12m') and not (t['level'] == 'lost_12m' and a.get("st") == 'Lost Loan'): continue
        want = t['stage']
        o = live.get(cid) or opp_of(cid)
        if not o: NOTES["asserted card missing (deleted?) - not recreated"] += 1; continue
        cur = SNAME.get(o["pipelineStageId"], "?")
        if cur != want:
            body = {"pipelineStageId": STG[want], "status": OSTAT[want]}
            MOVES[(cur, want)] += 1; CNT["reassert_moves"] += 1
            OVERW.append({"cid": cid, "oid": o["id"], "from": cur, "to": want, "why": "manual move of sync-only stage"})
            if o.get("status") != OSTAT[want]: STATUS[(o.get("status"), OSTAT[want])] += 1
            CNT["cards_updated"] += 1; gwrite("opp-update", "PUT", f"/opportunities/{o['id']}", body)
            asserted[cid] = {"o": o["id"], "st": want, "lvl": t['level']}
        elif o.get("status") != OSTAT[want]:
            STATUS[(o.get("status"), OSTAT[want])] += 1; CNT["cards_updated"] += 1
            gwrite("opp-update", "PUT", f"/opportunities/{o['id']}", {"status": OSTAT[want]})

    log(f"re-assert done; reads {dict(READS)}")
    # ---- 5. WAVV: 2-try rule + disposition mapping backstop (Caleb approved t36s453)
    # WAVV lists a call when it STARTS, before it has a disposition. So each run re-reads a lookback window and keeps a
    # ledger of call ids (W["calls"]: id -> [startedAt, disposition processed so far ("" = none yet), tries counted 0/1]).
    # Calls still without a disposition are re-checked with GET /calls/{id} until they have one or WAVV_PENDING_H hours pass.
    # Stage decisions use the newest call per contact (an older call never moves a card); a call is evaluated once its
    # disposition is known (or it ended without one) and then not again unless that disposition changes.
    W = S["wavv"]; att = W.setdefault("att", {}); cursor = W.get("cursor")
    LOOKBACK = dt.timedelta(minutes=int(os.environ.get("C5_WAVV_LOOKBACK_MIN", "45")))
    PENDING_H = float(os.environ.get("C5_WAVV_PENDING_H", "3"))
    LEDGER_H = max(24.0, PENDING_H + 1)
    def wavv_get(params=None, call_id=None):
        global LAST_STATUS
        LAST_STATUS = None
        url = "https://api.wavv.com/v3/calls" + ("/" + urllib.parse.quote(call_id) if call_id else "?" + urllib.parse.urlencode(params))
        return _http(url, "GET", None, {"Authorization": "Bearer " + K, "Accept": "application/json"}, tries=8)
    NA_N = {re.sub(r"\s+", " ", x.strip().lower()) for x in NA}
    def dnorm(d):
        d = re.sub(r"\s+", " ", str(d or "").strip().lower())
        return "" if d == "none" else d
    K = os.environ["WAVV_API_KEY"]
    full = not att
    since_dt = dt.datetime(2015, 1, 1, tzinfo=dt.timezone.utc) if full else (iso(cursor) or NOW) - LOOKBACK
    since = since_dt.strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"
    raw = {}; cur_ = None
    while True:
        p_ = {"limit": 200, "startedAfter": since}
        if cur_: p_["cursor"] = cur_
        body = wavv_get(p_)
        READS["wavv"] += 1
        if "_err" in body: raise SystemExit(f"WAVV fetch failed: {body.get('_err')}")
        d = body.get("data") or []
        for c in d:
            if c.get("id") and c.get("contactId") and c.get("direction") == "outbound" and c.get("startedAt"):
                raw[c["id"]] = c
        cur_ = body.get("nextCursor")
        if not cur_ or not d: break

    ledger = W.get("calls")
    baseline_ledger = ledger is None          # first run with the ledger: history up to the cursor was already counted
    if baseline_ledger: ledger = {}
    rechecked = 0
    for call_id, e in list(ledger.items()):
        if call_id in raw or (e[1] and e[4]): continue   # re-fetch: no disposition yet, or dispositioned but not evaluated (deferred/reset)
        if (NOW - (iso(e[0]) or NOW)).total_seconds() / 3600 > PENDING_H: continue
        body = wavv_get(call_id=call_id); READS["wavv_recheck"] += 1; rechecked += 1
        if "_err" in body:
            if LAST_STATUS == 404: ledger.pop(call_id, None)
            continue
        c = body.get("data", body) if isinstance(body, dict) else {}
        if isinstance(c, dict) and c.get("id") and c.get("contactId") and c.get("direction", "outbound") == "outbound" and c.get("startedAt"):
            raw[c["id"]] = c
    CNT["wavv_pending_rechecked"] = rechecked

    newmax = cursor; new_calls = 0; late = 0
    order = sorted(raw.values(), key=lambda c: (c["startedAt"], c["id"]))
    for c in order:
        call_id, ts, cid, disp = c["id"], c["startedAt"], c["contactId"], dnorm(c.get("disposition"))
        e = ledger.get(call_id)
        if e is None:
            if baseline_ledger and not full and ts <= (cursor or ""):
                # try count already recorded by earlier runs (never recount). Stage: only calls started within the lookback
                # window before this run are still eligible (recent calls the old code saw without a disposition).
                recent = (iso(ts) or NOW) >= since_dt          # the lookback window start (cursor - lookback), fixed per run
                ledger[call_id] = [ts, disp, 1 if disp in NA_N else 0, cid, 0 if recent else 1]; continue
            a = att.setdefault(cid, [0, "", "", 0])
            if disp in NA_N: a[0] += 1; a[1] = ts
            if ts >= a[2]: a[2] = ts; a[3] = 1 if disp in NA_N else 0
            ledger[call_id] = [ts, disp, 1 if disp in NA_N else 0, cid, 0]
            if ts > (cursor or "") or full:
                new_calls += 1; newmax = max(newmax or ts, ts)
            changed.add(call_id)
        else:
            if disp and disp != e[1]:                     # disposition arrived (or was corrected) after the call was listed
                a = att.setdefault(cid, [0, "", "", 0])
                if disp in NA_N and not e[2]: a[0] += 1; a[1] = max(a[1], ts); e[2] = 1
                if ts >= a[2]: a[3] = 1 if disp in NA_N else 0
                if e[1]: NOTES["wavv disposition changed after processing"] += 1
                else: late += 1
                e[1] = disp; e[4] = 0
                changed.add(call_id)
    W["cursor"] = newmax
    CNT["wavv_calls_new_since_cursor"] = new_calls; CNT["wavv_late_dispositions"] = late

    # newest call per contact in the window (latest call wins)
    newest = {}
    for c in order:
        k = (c["startedAt"], c["id"])
        if c["contactId"] not in newest or k > (newest[c["contactId"]]["startedAt"], newest[c["contactId"]]["id"]):
            newest[c["contactId"]] = c

    DMAP = {"interested": "Connected / Interested", "appointment set": "Connected / Interested", "callback": "Callback",
            "not interested": "Nurture / Not Interested", "bad number": "Dead: Bad # / DNC", "do not contact": "Dead: Bad # / DNC",
            "dnc": "Dead: Bad # / DNC"}
    ATTEMPT_D = {"no answer", "voice message", "voicemail", "", "call blocked", "blocked"}
    EARLY = ("New Lead", "Emailed / Not Called")
    TWO_TRY_FROM = ("New Lead", "Emailed / Not Called", "Attempting Contact")
    todo = []
    for c in order:
        e = ledger[c["id"]]
        if e[4]: continue                                  # already evaluated in a live run (or pre-ledger history)
        cid = c["contactId"]; nc = newest[cid]
        if (nc["startedAt"], nc["id"]) != (c["startedAt"], c["id"]):
            e[4] = 1; NOTES["wavv call superseded by a newer call for the contact"] += 1; continue
        disp = dnorm(c.get("disposition"))
        if not disp and not c.get("endedAt"):
            NOTES["wavv call still in progress (wait for next run)"] += 1; continue
        todo.append((c, disp))
    CNT["wavv_calls_to_evaluate"] = len(todo)

    done_ids = set()
    for c, disp in todo:
        cid = c["contactId"]; a = att.get(cid) or [0, "", "", 0]
        o = opp_of(cid)
        if o is None:
            NOTES["wavv contact has no Truly Pipeline card"] += 1; done_ids.add(c["id"]); continue
        if o.get("status") != "open": NOTES["wavv contact card not open (left alone)"] += 1; done_ids.add(c["id"]); continue
        cur = SNAME.get(o["pipelineStageId"], "?")
        if cur not in REP_STAGES: NOTES[f"wavv contact card in loan/unknown stage (left alone)"] += 1; done_ids.add(c["id"]); continue
        want = why = None
        if disp in NA_N and a[0] >= 2 and a[3] == 1:
            if cur in TWO_TRY_FROM: want, why = "Nurture / Not Interested", "2-try rule"
            else: NOTES[f"2-try contact left alone (card in {cur})"] += 1
        elif disp in DMAP:
            want, why = DMAP[disp], f"disposition {disp}"
        elif disp in ATTEMPT_D:
            if cur in EARLY: want, why = "Attempting Contact", f"disposition {disp or 'none'}"
            else: NOTES[f"attempt disposition, card left in {cur}"] += 1
        else:
            NOTES[f"unmapped disposition '{disp}' (left alone)"] += 1
        if not want or want == cur:
            if want == cur: CNT["wavv_already_in_target_stage"] += 1
            done_ids.add(c["id"]); continue
        r_ = gwrite("opp-update", "PUT", f"/opportunities/{o['id']}", {"pipelineStageId": STG[want]})
        if not DRY and "_err" in r_:
            NOTES["wavv move deferred (write refused/cap/floor); retried next run"] += 1; continue
        done_ids.add(c["id"])
        MOVES[(cur, want)] += 1; CNT["cards_updated"] += 1
        CNT["nurture_moves" if why == "2-try rule" else "wavv_disposition_moves"] += 1
        WAVV_PLAN.append({"opp": o["id"], "from": cur, "to": want, "why": why, "call_started": c["startedAt"]})
    if not DRY:
        for call_id in done_ids: ledger[call_id][4] = 1
    for call_id in [k for k, e in ledger.items()
                    if (NOW - (iso(e[0]) or NOW)).total_seconds() / 3600 > (LEDGER_H if e[1] else max(LEDGER_H, PENDING_H))]:
        del ledger[call_id]
    W["calls"] = ledger
    CNT["wavv_pending_no_disposition"] = sum(1 for e in ledger.values() if not e[1])

    log(f"WAVV done: {new_calls} new calls; reads {dict(READS)}")
    # ---- 6. remind-* tags (state 'sent' keeps each reminder to once per event)
    golive = iso(S.get("goLive")); sent = S["sent"]; REM = collections.Counter(); SUPP = collections.Counter(); PROJ = collections.Counter()
    pend = []                                         # (cid, tag, key, baseline-able)
    def due(key, cid, tag, baseline_ok=True): 
        if key not in sent: pend.append((cid, tag, key, baseline_ok))
    # funded intervals (Nexys closingDate) and lost-30
    for ln, v in L.items():
        x = byln.get(ln); cid = v.get("c")
        if not x or not cid: continue
        if x['loanStatus'] == 'funded':
            cd = pdate(x['closingDate'])
            if cd:
                for days, tag in FUNDED_REM:
                    lag = (TODAY - (cd + dt.timedelta(days=days))).days
                    if 0 <= lag < CATCHUP_DAYS: due(f"{tag}|{ln}", cid, tag, False)
                    elif -7 <= lag < 0: PROJ[tag] += 1
        if x['loanStatus'] in LOST:
            ld = pdate(v.get("lostAt")) or (dt.datetime.fromtimestamp(int(x['asOf']) / 1000).date() if str(x.get('asOf') or '').isdigit() else None)
            if ld:
                lag = (TODAY - (ld + dt.timedelta(days=30))).days
                if 0 <= lag < CATCHUP_DAYS: due(f"remind-lost-30|{ln}", cid, "remind-lost-30", False)
                elif -7 <= lag < 0: PROJ["remind-lost-30"] += 1
    # stale (7 days no activity) + interested follow-up: read the worked stages
    worked = {}
    for sname in ("Connected / Interested", "Callback"):          # stale rule: Interested + Callback only (Caleb, Dec 7)
        sa = None
        while True:
            q = f"?location_id={LOC}&pipeline_id={PID}&pipeline_stage_id={STG[sname]}&status=open&limit=100" + (f"&startAfter={sa[0]}&startAfterId={sa[1]}" if sa else "")
            r = gread("GET", "/opportunities/search", q=q); os_ = r.get("opportunities") or []
            for o in os_: worked[o["id"]] = (sname, o)
            m = r.get("meta") or {}
            if len(os_) < 100 or not m.get("startAfterId"): break
            sa = (m["startAfter"], m["startAfterId"])
    for oid, (sname, o) in worked.items():
        cid = o["contactId"]; tags = set((o.get("contact") or {}).get("tags") or [])
        lastcall = iso((att.get(cid) or [0, "", "", 0])[2])
        acts = [iso(o.get("lastStageChangeAt")), iso(o.get("lastStatusChangeAt")), iso(o.get("createdAt")), lastcall]
        act = max(a for a in acts if a)
        age = (NOW - act).total_seconds() / 86400
        if age >= STALE_DAYS: due(f"remind-stale|{oid}|{act.isoformat()}", cid, "remind-stale")
        elif age >= STALE_DAYS - 7: PROJ["remind-stale"] += 1
        if sname == "Connected / Interested":
            entry = iso(o.get("lastStageChangeAt")) or iso(o.get("createdAt"))
            called_after = lastcall and entry and lastcall > entry
            ea = (NOW - entry).total_seconds() / 86400
            if golive and entry < golive: pass                                   # seeded before go-live: never reminded
            elif ea >= INTERESTED_DAYS and not called_after: due(f"remind-interested|{oid}|{entry.isoformat()}", cid, "remind-interested")
            elif not called_after: PROJ["remind-interested"] += 1
    CNT["worked_cards_read"] = len(worked)
    # second attempt due: 1 try so far, last try ATTEMPT_DAYS+ ago (within catch-up window), card still in New Lead / Attempting Contact
    acand = []
    for cid, a in att.items():
        if a[0] == 1 and a[3] == 1 and a[1]:
            age = (NOW - iso(a[1])).total_seconds() / 86400
            if ATTEMPT_DAYS <= age < ATTEMPT_DAYS + CATCHUP_DAYS and f"remind-attempt|{cid}|{a[1]}" not in sent: acand.append(cid)
            elif ATTEMPT_DAYS - 1 <= age < ATTEMPT_DAYS: PROJ["remind-attempt (next 24h, before stage check)"] += 1
    CNT["remind_attempt_candidates_before_stage_check"] = len(acand)
    baseline = BASELINE_SUPPRESS and not S.get("baselined")
    if baseline:
        # first live run: everything already due is recorded as handled without tagging, so skip the per-card stage check
        for cid in acand: sent[f"remind-attempt|{cid}|{att[cid][1]}"] = "baseline"
        REM["remind-attempt"] += len(acand); SUPP["remind-attempt"] += len(acand); NOTES["remind-attempt baseline: stage not checked"] += len(acand)
        acand = []
    for cid in sorted(acand):
        k = f"remind-attempt|{cid}|{att[cid][1]}"
        o = opp_of(cid)
        if o and o.get("status") == "open" and SNAME.get(o["pipelineStageId"]) in ("New Lead", "Attempting Contact"): due(k, cid, "remind-attempt")
        else: sent[k] = "not-eligible"              # evaluated once; never re-checked every hour
    for cid, tag, key, bok in pend:
        REM[tag] += 1
        if baseline and bok: SUPP[tag] += 1; sent[key] = RUN_ISO; continue
        if cid.startswith("NEW"): TAGADD[tag] += 1; sent[key] = RUN_ISO; continue
        r_ = gwrite("tags-add", "POST", f"/contacts/{cid}/tags", {"tags": [tag]})
        if "_err" in r_: NOTES["reminder deferred (write refused)"] += 1; continue
        TAGADD[tag] += 1; sent[key] = RUN_ISO
    if not DRY:
        S["baselined"] = True
        if not S.get("goLive"): S["goLive"] = RUN_ISO
    # prune sent keys older than 400 days
    cutoff = (NOW - dt.timedelta(days=400)).strftime("%Y-%m-%dT")
    for k in [k for k, v in sent.items() if v < cutoff]: del sent[k]

    log(f"reminders done; reads {dict(READS)}")
    # ---- 7. region tags for new/changed direct-investor / broker-prospect / elementix contacts
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from region import region
    FUNDED_STATE_FIELD = "SFBdH3z5X1SV0gYV24RW"  # contact.funded_state (TEXT), last-resort region fallback
    region_refused = False
    rsince = S.get("regionSince") or RUN_ISO; rplan = collections.defaultdict(list); rseen = set(); rnone = 0
    for gtag in ("type:direct-investor", "type:broker-prospect", "elementix"):
        sa = None
        while True:
            b = {"locationId": LOC, "pageLimit": 500, "filters": [{"field": "tags", "operator": "eq", "value": gtag},
                 {"field": "dateUpdated", "operator": "range", "value": {"gt": rsince, "lt": RUN_ISO}}]}
            if sa: b["searchAfter"] = sa
            r = gread("POST", "/contacts/search", b)
            if "_err" in r: NOTES["region search error"] += 1; break
            cs = r.get("contacts") or []
            for c in cs:
                if c["id"] in rseen: continue
                rseen.add(c["id"]); t = set(c.get("tags") or [])
                if "region:west" in t or "region:east" in t: continue
                dg = re.sub(r'\D', '', c.get('phone') or '')
                if len(dg) == 11 and dg[0] == '1': dg = dg[1:]
                fsv = next((f.get("value") for f in (c.get("customFields") or []) if f.get("id") == FUNDED_STATE_FIELD), None)
                rg, _m = region({"st": c.get("state"), "country": c.get("country"), "tz": c.get("timezone"), "ac": dg[:3] if len(dg) == 10 else None,
                                 "fs": fsv if isinstance(fsv, str) else None})
                if rg: rplan[rg].append(c["id"])
                else: rnone += 1
            if len(cs) < 500 or not cs[-1].get("searchAfter"): break
            sa = cs[-1]["searchAfter"]
    CNT["region_contacts_checked"] = len(rseen); CNT["region_untaggable_no_state_tz_phone"] = rnone
    for rg, ids in rplan.items():
        TAGADD[rg] += len(ids)
        for i in range(0, len(ids), 100):
            rr_ = gwrite("tags-bulk-add", "POST", "/contacts/bulk/tags/update/add", {"locationId": LOC, "contacts": ids[i:i + 100], "tags": [rg]})
            if "_err" in rr_: region_refused = True
    if not region_refused: S["regionSince"] = RUN_ISO
    else: NOTES["region tagging deferred (write refused); window kept"] += 1

    # ---- summary
    S.pop("_prev", None)
    S["overwrites"] += [dict(o, t=RUN_ISO) for o in OVERW]
    summ = {"run": RUN_ISO, "dry_run": DRY, "first_run_from_seed": first_run, "darin_mode": DARIN_MODE, "counts": dict(CNT),
            "moves": {f"{a} -> {b}": n for (a, b), n in MOVES.most_common()}, "status_changes": {f"{a} -> {b}": n for (a, b), n in STATUS.most_common()},
            "tags_added": dict(TAGADD), "tags_removed": dict(TAGDEL), "reminders_due": dict(REM), "reminders_baseline_suppressed": dict(SUPP),
            "reminders_projected_next_7_days": dict(PROJ), "manual_move_overwrites": len(OVERW),
            "overwrites_by_from_to": dict(collections.Counter(f"{o['from']} -> {o['to']}" for o in OVERW)),
            "wavv_move_plan": WAVV_PLAN,
            "notes": dict(NOTES), "reads": dict(READS), "writes": dict(WRITES), "writes_total": sum(WRITES.values()),
            "ghl_daily_remaining_at_end": H["daily"]}
    json.dump(summ, open(os.path.join(OUT_D, "c5_summary.json"), "w"), indent=1, default=str)
    log(json.dumps(summ, indent=1, default=str))
    json.dump(AUDIT, open(os.path.join(OUT_D, "c5_writes.json"), "w"), default=str)
    if DRY: log("DRY RUN: no GHL writes made; state not saved.")
    else: save_state(S); log("state saved")

if __name__ == "__main__":
    main()
