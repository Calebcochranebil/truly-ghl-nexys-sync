#!/usr/bin/env python3
"""GP-6 combine (READ ONLY): classify every open New Lead card in Truly Pipeline by contact history and propose target stages.
Inputs: shard artifacts in shards/*/gp6_*.json (messages export), WAVV API (read), GHL pipeline + contact searches (read), data/c5_state.json.
Outputs: out/gp6_summary.json (aggregates), out/gp6_plan.json (ids + target stage only)."""
import os, sys, json, glob, time, re, collections, datetime as dt, urllib.request, urllib.error, urllib.parse, random
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); OUT = os.path.join(ROOT, "out"); os.makedirs(OUT, exist_ok=True)
LOC = "UnRg5aucXmJAUcbB3WWh"; PID = "YY0ImciSQ8wSPRuu9qLi"; NEWLEAD = "41474241-2c0e-45ee-8e97-853eb91c737a"; WAVV_FIELD = "AwFkfSt3wpbWfwmUZDb1"
READS = collections.Counter(); daily = [None]
def http(url, headers, tries=8):
    for t in range(tries):
        try:
            resp = urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=120)
            try: daily[0] = int(resp.headers.get("x-ratelimit-daily-remaining"))
            except Exception: pass
            return json.load(resp)
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500: time.sleep(min(60, 3 * (t + 1))); continue
            return {"_err": e.code}
        except Exception: time.sleep(min(60, 3 * (t + 1)))
    return {"_err": "retries"}
def ghl(method, path, body=None, q=""):
    READS["ghl"] += 1; time.sleep(0.2)
    h = {"Authorization": "Bearer " + os.environ["GHL_API_TOKEN"], "Version": "2021-07-28", "Content-Type": "application/json", "Accept": "application/json", "User-Agent": "truly-ghl-gp6-readonly/1.0"}
    for t in range(8):
        try:
            r = urllib.request.Request("https://services.leadconnectorhq.com" + path + q, method=method, headers=h, data=json.dumps(body).encode() if body is not None else None)
            resp = urllib.request.urlopen(r, timeout=120)
            try: daily[0] = int(resp.headers.get("x-ratelimit-daily-remaining"))
            except Exception: pass
            return json.load(resp)
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500: time.sleep(min(60, 3 * (t + 1))); continue
            return {"_err": e.code}
        except Exception: time.sleep(min(60, 3 * (t + 1)))
    return {"_err": "retries"}
def log(s): print(s, flush=True)
def main():
    # 1. shards
    C = collections.defaultdict(lambda: [0] * 12); src = collections.Counter(); msgs = 0; partial = []
    for f in sorted(glob.glob(os.path.join(ROOT, "shards*", "**", "gp6_*.json"), recursive=True)):
        d = json.load(open(f)); msgs += d["messages"]
        if d.get("partial"): partial.append(os.path.basename(f))
        for k, v in d["sources"].items(): src[k] += v
        for cid, a in d["counts"].items():
            t = C[cid]
            for i in range(12): t[i] += a[i]
    log(f"shards: {msgs} messages, {len(C)} contacts, partial {partial}")
    # 2. open New Lead cards
    cards = []; sa = None
    while True:
        q = f"?location_id={LOC}&pipeline_id={PID}&pipeline_stage_id={NEWLEAD}&status=open&limit=100" + (f"&startAfter={sa[0]}&startAfterId={sa[1]}" if sa else "")
        r = ghl("GET", "/opportunities/search", q=q)
        if "_err" in r: raise SystemExit("opp search failed")
        os_ = r.get("opportunities") or []
        for o in os_:
            cards.append({"opp": o["id"], "cid": o["contactId"], "owner": o.get("assignedTo"), "created": o.get("createdAt"), "tags": set((o.get("contact") or {}).get("tags") or [])})
        m = r.get("meta") or {}
        if len(os_) < 100 or not m.get("startAfterId"): break
        sa = (m["startAfter"], m["startAfterId"])
    log(f"new lead open cards {len(cards)}")
    users = {u["id"]: u.get("name") for u in ghl("GET", "/users/search", q=f"?companyId=9fpVag16WeGGonCISl2Y&locationId={LOC}&limit=100").get("users", [])}
    # 3. call-board field (contacts) -- only need ids with the field filled
    wf = set(); sa = None
    while True:
        b = {"locationId": LOC, "pageLimit": 500}
        if sa: b["searchAfter"] = sa
        r = ghl("POST", "/contacts/search", b)
        if "_err" in r: raise SystemExit("contact search failed")
        cs = r.get("contacts") or []
        for c in cs:
            if any(f.get("id") == WAVV_FIELD and f.get("value") for f in (c.get("customFields") or [])): wf.add(c["id"])
        if len(cs) < 500 or not cs[-1].get("searchAfter"): break
        sa = cs[-1]["searchAfter"]
    # 4. WAVV API full history
    wv = collections.defaultdict(collections.Counter); cur = None
    while True:
        p = {"limit": 200, "startedAfter": "2015-01-01T00:00:00Z"}
        if cur: p["cursor"] = cur
        r = http("https://api.wavv.com/v3/calls?" + urllib.parse.urlencode(p), {"Authorization": "Bearer " + os.environ["WAVV_API_KEY"], "Accept": "application/json"})
        READS["wavv"] += 1
        if "_err" in r: raise SystemExit("WAVV failed")
        d = r.get("data") or []
        for c in d:
            if c.get("contactId") and c.get("direction") == "outbound": wv[c["contactId"]][str(c.get("disposition"))] += 1
            elif c.get("contactId"): wv[c["contactId"]]["_inbound"] += 1
        cur = r.get("nextCursor")
        if not cur or not d: break
    st = {}
    try: st = json.load(open(os.path.join(ROOT, "data", "c5_state.json")))["wavv"]["att"]
    except Exception: pass
    # 5. classify
    INT = {"Interested"}; CB = {"Callback", "Appointment Set", "Follow Up"}; NI = {"Not Interested"}; BAD = {"Do Not Contact", "Bad Number", "Disconnected", "Wrong Number"}
    plan = []; S = collections.Counter(); X = collections.defaultdict(collections.Counter)
    def grp(t):
        di, bp = "type:direct-investor" in t, "type:broker-prospect" in t
        return "both" if di and bp else "direct-investor" if di else "broker-prospect" if bp else "other"
    def reg(t): return "west" if "region:west" in t else "east" if "region:east" in t else "none"
    for c in cards:
        cid = c["cid"]; a = C.get(cid, [0] * 12); t = c["tags"]; w = wv.get(cid, collections.Counter()); wtags = {x for x in t if x.startswith("wavv-")}
        ghl_tries = a[1] + a[2]; wavv_tries = w.get("Voice Message", 0) + w.get("No Answer", 0)
        tries = max(ghl_tries, wavv_tries)
        answered = a[0] > 0 or any(w.get(k, 0) for k in w if k not in ("Voice Message", "No Answer", "None", "None", "_inbound", "Call Blocked", "Canceled"))
        disp = set(k for k in w if k in INT | CB | NI | BAD) | ({"Interested"} if "wavv-interested" in wtags else set()) | ({"Callback"} if wtags & {"wavv-callback", "wavv-appointment-set"} else set()) \
            | ({"Not Interested"} if "wavv-not-interested" in wtags else set()) | ({"Bad Number"} if wtags & {"wavv-bad-number", "wavv-do-not-contact"} else set())
        any_call_out = sum(a[0:4]) > 0 or sum(w[k] for k in w if k != "_inbound") > 0 or bool(wtags) or cid in wf or cid in st
        call_in = a[4] > 0 or w.get("_inbound", 0) > 0
        rep_email = a[5] > 0; bulk_email = a[6] > 0 or any(x.startswith("ramp-send") or x in ("ramp-sent",) for x in t)
        rep_sms = a[8] > 0; bulk_sms = a[9] > 0
        inbound_msg = a[7] > 0 or a[10] > 0 or call_in
        outbound_any = any_call_out or rep_email or bulk_email or rep_sms or bulk_sms
        strict = outbound_any                                  # A: any call attempt, any email (rep or bulk), any SMS
        reponly = any_call_out or rep_email or rep_sms          # B: calls + rep 1:1 messages; bulk/automated email/sms do not count
        inbound_only = (not outbound_any) and inbound_msg
        if disp & BAD: tgt = "Dead: Bad # / DNC"
        elif "Interested" in disp: tgt = "Connected / Interested"
        elif disp & CB: tgt = "Callback"
        elif "Not Interested" in disp: tgt = "Nurture / Not Interested"
        elif tries >= 2: tgt = "Nurture / Not Interested"
        elif any_call_out: tgt = "Attempting Contact"
        elif strict: tgt = "Attempting Contact (message only)"
        else: tgt = None
        kind = "call" if any_call_out else "msg-only" if strict else "inbound-only" if inbound_only else "never"
        g, r_, o = grp(t), reg(t), users.get(c["owner"], "(unassigned)" if not c["owner"] else "(other)")
        S["cards"] += 1; S[f"kind:{kind}"] += 1
        S["A_strict_contacted"] += strict; S["B_reponly_contacted"] += reponly
        S["called_any"] += any_call_out; S["call_answered"] += answered and any_call_out; S["call_inbound"] += call_in
        S["rep_email"] += rep_email; S["bulk_email_only"] += bulk_email and not rep_email; S["bulk_email_any"] += bulk_email
        S["rep_sms"] += rep_sms; S["bulk_sms_any"] += bulk_sms; S["inbound_only"] += inbound_only
        S["msg_only_rep"] += (not any_call_out) and (rep_email or rep_sms); S["msg_only_bulk"] += (not any_call_out) and not (rep_email or rep_sms) and (bulk_email or bulk_sms)
        S["answered_no_disposition"] += (answered and any_call_out and not disp and tries < 2)
        S["tries>=2"] += tries >= 2; S["tries==1"] += tries == 1
        if cid in wf and not (a[0:4] != [0, 0, 0, 0] or wv.get(cid) or wtags or cid in st): S["only_callboard_field"] += 1
        created = c["created"] or ""
        for lab, flag in (("A", strict), ("B", reponly)):
            if not flag: continue
            tg = tgt if tgt else ("Attempting Contact (message only)" if lab == "A" else None)
            if lab == "B" and not any_call_out and not (rep_email or rep_sms): tg = None
            if tg:
                X[f"target_{lab}"][tg] += 1; X[f"target_{lab}_group"][f"{tg} | {g}"] += 1; X[f"target_{lab}_region"][f"{tg} | {r_}"] += 1; X[f"target_{lab}_owner"][f"{tg} | {o}"] += 1
        plan.append({"opp": c["opp"], "cid": cid, "kind": kind, "A": strict, "B": reponly, "target": tgt, "tries": tries, "ans": bool(answered and any_call_out), "disp": sorted(disp)})
    random.seed(11)
    mv = [p for p in plan if p["A"]]; st_ = [p for p in plan if not p["A"]]
    sample = {"contacted": [(p["opp"], p["cid"], p["target"]) for p in random.sample(mv, min(20, len(mv)))], "clean": [(p["opp"], p["cid"]) for p in random.sample(st_, min(20, len(st_)))]}
    summ = {"run": dt.datetime.now(dt.timezone.utc).isoformat(), "export_messages": msgs, "export_contacts": len(C), "partial_shards": partial, "counts": dict(S),
            "targets": {k: dict(v.most_common()) for k, v in X.items()}, "message_sources": dict(src.most_common(40)), "sample": sample, "reads": dict(READS), "ghl_daily_remaining": daily[0]}
    json.dump(summ, open(os.path.join(OUT, "gp6_summary.json"), "w"), indent=1)
    json.dump(plan, open(os.path.join(OUT, "gp6_plan.json"), "w"), separators=(",", ":"))
    log(json.dumps({k: v for k, v in summ.items() if k != "sample"}, indent=1))
if __name__ == "__main__": main()
