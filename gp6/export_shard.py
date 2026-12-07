#!/usr/bin/env python3
"""GP-6 shard (READ ONLY): page the GHL conversations messages export for one channel + date window and aggregate per contact.
usage: export_shard.py <Email|SMS|Call> <startDate> <endDate> <name>
Output out/gp6_<name>.json: {"counts": {contactId: [12 ints]}, "sources": {"<type>|<dir>|<source>|<status>": n}, "messages": n, "partial": bool}
Counters: 0 call-out answered, 1 call-out voicemail, 2 call-out no-answer/busy, 3 call-out other (failed/canceled),
4 call-in, 5 email-out rep (source app), 6 email-out auto (campaign/workflow/bulk/api/..), 7 email-in,
8 sms-out rep (app), 9 sms-out auto, 10 sms-in, 11 outbound email/sms that failed (ignored).
No message bodies, names, emails or phones are read or kept."""
import os, sys, json, time, collections, urllib.request, urllib.error
LOC = "UnRg5aucXmJAUcbB3WWh"; FLOOR = int(os.environ.get("GP6_DAILY_FLOOR", "30000")); PAUSE = float(os.environ.get("GP6_PAUSE", "0.4"))
ch, s, e, name = sys.argv[1:5]
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); OUT = os.path.join(ROOT, "out"); os.makedirs(OUT, exist_ok=True)
H = {"Authorization": "Bearer " + os.environ["GHL_API_TOKEN"], "Version": "2021-07-28", "Accept": "application/json", "User-Agent": "truly-ghl-gp6-readonly/1.0"}
cnt = collections.defaultdict(lambda: [0] * 12); src = collections.Counter(); n = 0; cur = None; partial = False; daily = None
FAIL = {"failed", "undelivered", "bounced", "rejected"}
def get(url):
    global daily
    for t in range(8):
        try:
            resp = urllib.request.urlopen(urllib.request.Request(url, headers=H), timeout=120)
            try: daily = int(resp.headers.get("x-ratelimit-daily-remaining"))
            except Exception: pass
            return json.load(resp)
        except urllib.error.HTTPError as ex:
            if ex.code == 429 or ex.code >= 500: time.sleep(min(60, 4 * (t + 1))); continue
            return {"_err": ex.code}
        except Exception: time.sleep(min(60, 4 * (t + 1)))
    return {"_err": "retries"}
while True:
    r = get(f"https://services.leadconnectorhq.com/conversations/messages/export?locationId={LOC}&channel={ch}&limit=500&startDate={s}&endDate={e}" + (f"&cursor={cur}" if cur else ""))
    if "_err" in r: partial = True; print("ERR", r["_err"], flush=True); break
    ms = r.get("messages") or []
    for m in ms:
        n += 1; cid = m.get("contactId"); mt = m.get("messageType") or ""; d = m.get("direction"); so = m.get("source") or ""; st = (m.get("status") or "")
        src[f"{mt}|{d}|{so}|{st}"] += 1
        if not cid: continue
        a = cnt[cid]; auto = so not in ("app",)
        if "CALL" in mt or mt == "TYPE_CAMPAIGN_VOICEMAIL":
            if d == "inbound": a[4] += 1
            elif st == "answered" or st == "completed": a[0] += 1
            elif st == "voicemail" or mt == "TYPE_CAMPAIGN_VOICEMAIL": a[1] += 1
            elif st in ("no-answer", "busy"): a[2] += 1
            else: a[3] += 1
        elif mt == "TYPE_EMAIL":
            if d == "inbound": a[7] += 1
            elif st in FAIL: a[11] += 1
            else: a[6 if auto else 5] += 1
        elif mt == "TYPE_SMS":
            if d == "inbound": a[10] += 1
            elif st in FAIL: a[11] += 1
            else: a[9 if auto else 8] += 1
    cur = r.get("nextCursor")
    if not ms or not cur: break
    if daily is not None and daily < FLOOR: partial = True; print("daily quota floor reached; stopping", flush=True); break
    time.sleep(PAUSE)
print(f"{name}: {n} messages, {len(cnt)} contacts, partial={partial}, daily_remaining={daily}", flush=True)
json.dump({"counts": cnt, "sources": src, "messages": n, "partial": partial}, open(os.path.join(OUT, f"gp6_{name}.json"), "w"), separators=(",", ":"))
