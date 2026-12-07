#!/usr/bin/env python3
"""GP-3 phase 1: find contacts that were NEVER called. READ ONLY: no GHL writes.
Signals that mean "called" (any one is enough):
  1. a GHL call message on the contact (conversations export, channel=Call: TYPE_CALL + TYPE_CUSTOM_CALL, inbound or outbound)
  2. any WAVV call record for the contact (WAVV API v3 /calls, full history, any direction/disposition)
  3. any wavv-* disposition tag, or remind-attempt
  4. the WAVV-written contact field "WAVV Call Board (Recent)" is non-empty
  5. C5 state WAVV try count (data/c5_state.json) > 0
Keeps only ids, tags of interest and dateAdded in memory. Never stores names/phones/emails/DOB.
Outputs: out/gp3_summary.json (aggregate + 20/20 sample ids) and out/gp3_never_called_ids.json (ids only; artifact, not git).
"""
import os, sys, json, time, datetime as dt, collections, urllib.request, urllib.error, urllib.parse, random
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); OUT = os.path.join(ROOT, "out"); os.makedirs(OUT, exist_ok=True)
LOC = "UnRg5aucXmJAUcbB3WWh"; WAVV_FIELD = "AwFkfSt3wpbWfwmUZDb1"
NOW = dt.datetime.now(dt.timezone.utc); READS = collections.Counter()
def http(url, headers, method="GET", body=None, tries=8):
    for t in range(tries):
        try:
            r = urllib.request.Request(url, method=method, headers=headers, data=json.dumps(body).encode() if body is not None else None)
            return json.load(urllib.request.urlopen(r, timeout=120))
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500: time.sleep(min(60, 3 * (t + 1))); continue
            return {"_err": e.code, "_body": e.read().decode(errors="replace")[:200]}
        except Exception: time.sleep(min(60, 3 * (t + 1)))
    return {"_err": "retries"}
GH = lambda: {"Authorization": "Bearer " + os.environ["GHL_API_TOKEN"], "Version": "2021-07-28", "Content-Type": "application/json",
              "Accept": "application/json", "User-Agent": "truly-ghl-gp3-readonly/1.0"}
def g(method, path, body=None, q=""):
    READS["ghl"] += 1; time.sleep(0.12)
    return http("https://services.leadconnectorhq.com" + path + q, GH(), method, body)
def log(s): print(s, flush=True)

def main():
    # 1. contacts (ids, tags, dateAdded, WAVV field only)
    C = {}; sa = None
    while True:
        b = {"locationId": LOC, "pageLimit": 500}
        if sa: b["searchAfter"] = sa
        r = g("POST", "/contacts/search", b)
        if "_err" in r: raise SystemExit(f"contact search failed {r['_err']}")
        cs = r.get("contacts") or []
        for c in cs:
            cf = {f.get("id"): f.get("value") for f in (c.get("customFields") or [])}
            C[c["id"]] = {"t": [x for x in (c.get("tags") or [])], "d": c.get("dateAdded"), "wf": bool(cf.get(WAVV_FIELD))}
        if len(C) % 20000 < 500: log(f"contacts {len(C)}")
        if len(cs) < 500 or not cs[-1].get("searchAfter"): break
        sa = cs[-1]["searchAfter"]
    log(f"contacts total {len(C)}")
    # 2. GHL call messages (export, channel=Call)
    msg = set(); cur = None; nmsg = 0; oldest = None; mtypes = collections.Counter()
    while True:
        q = f"?locationId={LOC}&channel=Call&limit=500" + (f"&cursor={cur}" if cur else "")
        r = g("GET", "/conversations/messages/export", q=q)
        if "_err" in r: raise SystemExit(f"message export failed {r['_err']}")
        ms = r.get("messages") or []
        for m in ms:
            nmsg += 1; mtypes[m.get("messageType")] += 1
            if m.get("contactId"): msg.add(m["contactId"])
            d = m.get("dateAdded")
            if d and (oldest is None or d < oldest): oldest = d
        cur = r.get("nextCursor")
        if not ms or not cur: break
    log(f"call messages {nmsg} contacts {len(msg)} oldest {oldest}")
    # 3. WAVV API, full history
    wv = set(); wcur = None; nw = 0; wno = 0
    while True:
        p = {"limit": 200, "startedAfter": "2015-01-01T00:00:00Z"}
        if wcur: p["cursor"] = wcur
        r = http("https://api.wavv.com/v3/calls?" + urllib.parse.urlencode(p), {"Authorization": "Bearer " + os.environ["WAVV_API_KEY"], "Accept": "application/json"})
        READS["wavv"] += 1
        if "_err" in r: raise SystemExit(f"WAVV failed {r['_err']}")
        d = r.get("data") or []
        for c in d:
            nw += 1
            if c.get("contactId"): wv.add(c["contactId"])
            else: wno += 1
        wcur = r.get("nextCursor")
        if not wcur or not d: break
    log(f"wavv calls {nw} contacts {len(wv)} without contactId {wno}")
    # 4. C5 state tries
    st = set()
    try: st = {k for k, v in json.load(open(os.path.join(ROOT, "data", "c5_state.json")))["wavv"]["att"].items() if v and (v[0] or v[2])}
    except Exception: pass
    # classify
    sig = collections.Counter(); never = []; called = []
    for cid, c in C.items():
        t = set(c["t"])
        s_tag = any(x.startswith("wavv-") for x in t) or "remind-attempt" in t
        flags = (cid in msg, cid in wv, s_tag, c["wf"], cid in st)
        for name, f in zip(("ghl_call_message", "wavv_api_call", "wavv_or_attempt_tag", "wavv_call_board_field", "c5_state_try"), flags):
            if f: sig[name] += 1
        (called if any(flags) else never).append(cid)
        if sum(flags) == 1: sig["only_" + ("ghl_call_message", "wavv_api_call", "wavv_or_attempt_tag", "wavv_call_board_field", "c5_state_try")[flags.index(True)]] += 1
    def grp(t): 
        di, bp = "type:direct-investor" in t, "type:broker-prospect" in t
        return "both" if di and bp else "direct-investor" if di else "broker-prospect" if bp else "other"
    def reg(t): return "west" if "region:west" in t else "east" if "region:east" in t else "none"
    cut = (NOW - dt.timedelta(days=30)).isoformat()
    by_g = collections.Counter(); by_r = collections.Counter(); by_gr = collections.Counter(); recent = 0; nexys = collections.Counter(); dnd_like = 0
    for cid in never:
        t = set(C[cid]["t"]); by_g[grp(t)] += 1; by_r[reg(t)] += 1; by_gr[f"{grp(t)}|{reg(t)}"] += 1
        d = C[cid]["d"] or ""
        if d.replace("Z", "+00:00") >= cut: recent += 1
        for x in ("nexys-loan-doing-business", "nexys-loan-funded", "nexys-loan-prequal", "nexys-loan-lost", "nexys approved"):
            if x in t: nexys[x] += 1
    random.seed(7)
    summ = {"run": NOW.isoformat(), "contacts_total": len(C), "never_called": len(never), "called": len(called),
            "signals_hit_contacts": dict(sig), "ghl_call_messages": nmsg, "ghl_call_message_types": dict(mtypes), "ghl_call_messages_oldest": oldest,
            "wavv_calls": nw, "wavv_calls_without_contactId": wno, "c5_state_try_contacts": len(st),
            "never_by_group": dict(by_g), "never_by_region": dict(by_r), "never_by_group_region": dict(by_gr),
            "never_created_last_30_days": recent, "never_with_nexys_tags": dict(nexys),
            "sample_never": random.sample(never, min(20, len(never))), "sample_called": random.sample(called, min(20, len(called))),
            "reads": dict(READS), "bulk_tag_calls_needed": -(-len(never) // 100)}
    json.dump(summ, open(os.path.join(OUT, "gp3_summary.json"), "w"), indent=1)
    json.dump(sorted(never), open(os.path.join(OUT, "gp3_never_called_ids.json"), "w"))
    log(json.dumps({k: v for k, v in summ.items() if not k.startswith("sample")}, indent=1))
if __name__ == "__main__": main()
