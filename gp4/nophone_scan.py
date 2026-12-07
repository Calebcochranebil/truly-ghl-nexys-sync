#!/usr/bin/env python3
"""GP-4 phase 1 (READ ONLY): Truly Pipeline cards whose contact has no phone number. No GHL writes.
Phones are only inspected in memory; outputs hold ids + aggregate counts only."""
import os, json, time, re, collections, urllib.request, urllib.error
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); OUT = os.path.join(ROOT, "out"); os.makedirs(OUT, exist_ok=True)
LOC = "UnRg5aucXmJAUcbB3WWh"; PID = "YY0ImciSQ8wSPRuu9qLi"; CF_LOANS = "n2CJ9yLn0NLBmptQUrKM"
STG = {"41474241-2c0e-45ee-8e97-853eb91c737a": "New Lead", "5fbd3832-b942-41f0-95cb-a833b789bc11": "Attempting Contact",
       "83ed2531-cb2d-499c-9522-98658b4a76f1": "Connected / Interested", "21a2fd04-d888-4195-8493-d53323af6513": "Callback",
       "a7a7c14f-5778-4440-9778-a386c1bbac98": "Nurture / Not Interested", "936ec7bf-6666-415a-8f77-d8fd3b85fdca": "Dead: Bad # / DNC",
       "1ca50ce9-e337-4ca7-b308-f809c0849b1e": "Active Loan", "d2a9f8a7-d3f3-4b5e-a748-b8dd259b7ddb": "Funded", "f16b09f2-e031-4ce9-90e8-9eca82a4671d": "Lost Loan"}
READS = collections.Counter()
def g(method, path, body=None, q=""):
    READS["ghl"] += 1; time.sleep(0.11)
    h = {"Authorization": "Bearer " + os.environ["GHL_API_TOKEN"], "Version": "2021-07-28", "Content-Type": "application/json", "Accept": "application/json", "User-Agent": "truly-ghl-gp4-readonly/1.0"}
    for t in range(8):
        try:
            r = urllib.request.Request("https://services.leadconnectorhq.com" + path + q, method=method, headers=h, data=json.dumps(body).encode() if body is not None else None)
            return json.load(urllib.request.urlopen(r, timeout=120))
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500: time.sleep(min(60, 3 * (t + 1))); continue
            return {"_err": e.code}
        except Exception: time.sleep(min(60, 3 * (t + 1)))
    return {"_err": "retries"}
def log(s): print(s, flush=True)
def phone_class(p):
    d = re.sub(r"\D", "", p or "")
    if not d: return "none"
    if len(d) == 11 and d[0] == "1": d = d[1:]
    if len(d) < 10: return "invalid:too-few-digits"
    if len(set(d)) == 1: return "invalid:repeated-digit"
    if len(d) == 10 and (d[0] in "01" or d[3] in "01"): return "invalid:bad-area-or-exchange"
    if len(d) == 10 and d[3:6] == "555" and d[6:8] == "01": return "invalid:555-01xx"
    if len(d) > 15: return "invalid:too-many-digits"
    return "ok"
def main():
    # contacts: phone, additional phones, tags, owner, Nexys Loan #s
    C = {}; sa = None
    while True:
        b = {"locationId": LOC, "pageLimit": 500}
        if sa: b["searchAfter"] = sa
        r = g("POST", "/contacts/search", b)
        if "_err" in r: raise SystemExit(f"contact search failed {r['_err']}")
        cs = r.get("contacts") or []
        for c in cs:
            main_ = phone_class(c.get("phone"))
            addl = [phone_class(x.get("phone") if isinstance(x, dict) else x) for x in (c.get("additionalPhones") or [])]
            best = "ok" if main_ == "ok" or "ok" in addl else ("invalid" if (main_.startswith("invalid") or any(a.startswith("invalid") for a in addl)) else "none")
            cf = {f.get("id"): f.get("value") for f in (c.get("customFields") or [])}
            C[c["id"]] = {"p": best, "pm": main_, "addl_ok": "ok" in addl, "inv": next((x for x in [main_] + addl if x.startswith("invalid")), None),
                          "t": [x for x in (c.get("tags") or []) if x.startswith(("type:", "region:", "nexys")) or x in ("previous closed won",)],
                          "loans": bool(cf.get(CF_LOANS)), "dnd": bool(c.get("dnd"))}
        if len(cs) < 500 or not cs[-1].get("searchAfter"): break
        sa = cs[-1]["searchAfter"]
    log(f"contacts {len(C)} reads {READS['ghl']}")
    # opportunities (all statuses)
    O = []; sa = None
    while True:
        q = f"?location_id={LOC}&pipeline_id={PID}&status=all&limit=100" + (f"&startAfter={sa[0]}&startAfterId={sa[1]}" if sa else "")
        r = g("GET", "/opportunities/search", q=q)
        if "_err" in r: raise SystemExit(f"opp search failed {r['_err']}")
        os_ = r.get("opportunities") or []
        for o in os_: O.append({"id": o["id"], "c": o["contactId"], "s": STG.get(o["pipelineStageId"], "?"), "st": o.get("status"), "a": o.get("assignedTo"), "ec": phone_class((o.get("contact") or {}).get("phone"))})
        m = r.get("meta") or {}
        if len(os_) < 100 or not m.get("startAfterId"): break
        sa = (m["startAfter"], m["startAfterId"])
        if len(O) % 20000 < 100: log(f"opps {len(O)}")
    log(f"opps {len(O)} reads {READS['ghl']}")
    users = {u["id"]: u.get("name") for u in g("GET", "/users/search", q=f"?companyId=9fpVag16WeGGonCISl2Y&locationId={LOC}&limit=100").get("users", [])}
    def grp(t):
        di, bp = "type:direct-investor" in t, "type:broker-prospect" in t
        return "both" if di and bp else "direct-investor" if di else "broker-prospect" if bp else "other"
    def reg(t): return "west" if "region:west" in t else "east" if "region:east" in t else "none"
    K = ("stage", "status", "group", "region", "owner", "nexys")
    agg = {"none": {k: collections.Counter() for k in K}, "invalid": {k: collections.Counter() for k in K}}
    tot = collections.Counter(); nophone = []; invalid = []; exc = []; missing = 0; addl_saved = 0; invk = collections.Counter(); dup = collections.Counter(o["c"] for o in O)
    for o in O:
        c = C.get(o["c"])
        if not c: missing += 1; continue
        if c["pm"] != "ok" and c["addl_ok"]: addl_saved += 1
        if c["p"] == "ok": tot["has_phone"] += 1; continue
        cls = c["p"]; tot[cls] += 1
        t = set(c["t"]); nx = sorted(x for x in t if x.startswith("nexys-loan-"))
        nlab = ",".join(x.replace("nexys-loan-", "") for x in nx if x != "nexys-loan-broker") or ("loan#s field only" if c["loans"] else "none")
        if "nexys-loan-broker" in t: nlab += "+broker"
        a = agg[cls]
        a["stage"][o["s"]] += 1; a["status"][o["st"]] += 1; a["group"][grp(t)] += 1; a["region"][reg(t)] += 1
        a["owner"][users.get(o["a"], "(unassigned)" if not o["a"] else "(other/deleted user)")] += 1; a["nexys"][nlab] += 1
        linked = bool(nx) or c["loans"] or o["s"] in ("Active Loan", "Funded", "Lost Loan")
        rec = {"opp": o["id"], "contact": o["c"], "stage": o["s"], "status": o["st"], "nexys": nlab}
        if cls == "none":
            nophone.append(rec)
            if linked: exc.append(rec)
        else: invalid.append(rec); invk[c["inv"]] += 1
    exc_by = collections.Counter(f"{e['stage']} | {e['nexys']}" for e in exc)
    summ = {"opps_total": len(O), "contacts_total": len(C), "opps_contact_missing": missing, "contacts_with_2plus_cards": sum(1 for v in dup.values() if v > 1),
            "cards": dict(tot), "cards_saved_by_additional_phone": addl_saved, "invalid_kinds": dict(invk),
            "no_phone": {k: dict(v.most_common()) for k, v in agg["none"].items()}, "invalid_phone": {k: dict(v.most_common()) for k, v in agg["invalid"].items()},
            "nexys_linked_no_phone_exceptions": len(exc), "exceptions_by_stage_nexys": dict(exc_by.most_common()),
            "reads": dict(READS)}
    json.dump(summ, open(os.path.join(OUT, "gp4_summary.json"), "w"), indent=1)
    json.dump({"no_phone": nophone, "invalid_phone": invalid}, open(os.path.join(OUT, "gp4_cards.json"), "w"))
    log(json.dumps(summ, indent=1))
if __name__ == "__main__": main()
