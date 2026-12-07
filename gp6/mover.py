#!/usr/bin/env python3
"""GP-6 LIVE mover (Caleb approved t34u). Moves open Truly Pipeline New Lead cards to the target stage in data/gp6_moves.json.
Idempotent/resumable: re-reads the cards still open in New Lead and only moves those (a moved card is no longer there).
One PUT /opportunities/{id} {pipelineStageId} per card; global rate limit; 429 backoff; stops at the daily quota floor.
Output: out/gp6_moves_result.json (opp ids, target, result code only)."""
import os, sys, json, time, threading, urllib.request, urllib.error, collections, concurrent.futures as cf
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__))); OUT = os.path.join(ROOT, "out"); os.makedirs(OUT, exist_ok=True)
LOC = "UnRg5aucXmJAUcbB3WWh"; PID = "YY0ImciSQ8wSPRuu9qLi"; NL = "41474241-2c0e-45ee-8e97-853eb91c737a"
RATE = float(os.environ.get("GP6_RATE", "9.0")); FLOOR = int(os.environ.get("GP6_FLOOR", "20000")); LIMIT = int(os.environ.get("GP6_LIMIT", "0"))
WORKERS = int(os.environ.get("GP6_WORKERS", "12")); ONLY = os.environ.get("GP6_ONLY", "")
H = {"Authorization": "Bearer " + os.environ["GHL_API_TOKEN"], "Version": "2021-07-28", "Content-Type": "application/json", "Accept": "application/json", "User-Agent": "truly-ghl-gp6-mover/1.0"}
daily = [None]; lock = threading.Lock(); nxt = [time.time()]; stop = threading.Event()
def pace():
    while True:
        m = time.gmtime().tm_min; r = RATE if not (22 <= m <= 29) else min(RATE, 5.0)   # leave room for the hourly C5 run at :23
        with lock:
            now = time.time()
            if nxt[0] <= now: nxt[0] = max(nxt[0], now - 1) + 1.0 / r; return
            w = nxt[0] - now
        time.sleep(w)
def req(method, path, body=None, q=""):
    for t in range(10):
        pace()
        try:
            r = urllib.request.Request("https://services.leadconnectorhq.com" + path + q, method=method, headers=H, data=json.dumps(body).encode() if body is not None else None)
            resp = urllib.request.urlopen(r, timeout=60)
            try: daily[0] = int(resp.headers.get("x-ratelimit-daily-remaining"))
            except Exception: pass
            return 200, json.load(resp)
        except urllib.error.HTTPError as e:
            if e.code == 429 or e.code >= 500: time.sleep(min(30, 2 * (t + 1))); continue
            return e.code, {}
        except Exception: time.sleep(min(30, 2 * (t + 1)))
    return -1, {}
def log(s): print(time.strftime("%H:%M:%S", time.gmtime()) + "Z " + s, flush=True)
def main():
    t0 = time.time(); plan = json.load(open(os.path.join(ROOT, "data", "gp6_moves.json")))
    cur = set(); sa = None
    while True:
        q = f"?location_id={LOC}&pipeline_id={PID}&pipeline_stage_id={NL}&status=open&limit=100" + (f"&startAfter={sa[0]}&startAfterId={sa[1]}" if sa else "")
        c, r = req("GET", "/opportunities/search", q=q)
        if c != 200: raise SystemExit(f"opp search failed {c}")
        os_ = r.get("opportunities") or []
        cur.update(o["id"] for o in os_ if o.get("pipelineStageId") == NL)
        m = r.get("meta") or {}
        if len(os_) < 100 or not m.get("startAfterId"): break
        sa = (m["startAfter"], m["startAfterId"])
    todo = [(o, plan[o]) for o in cur if o in plan]
    order = collections.Counter(v for _, v in todo)
    if ONLY: todo = [x for x in todo if x[1] in ONLY.split(",")]
    EM = "5d6ca389-5f5c-4467-90e7-4311db6844ea"; todo.sort(key=lambda x: 0 if x[1] == EM else 1)   # Emailed / Not Called first (not touched by the WAVV/C5 disposition movers)
    if LIMIT: todo = todo[:LIMIT]
    if os.environ.get("GP6_CANARY"):
        k = int(os.environ["GP6_CANARY"]); seen = collections.Counter(); keep = []
        for x in todo:
            if order[x[1]] < 100 or seen[x[1]] < k: keep.append(x); seen[x[1]] += 1
        todo = keep
    log(f"open New Lead now {len(cur)}; in plan {sum(1 for o in cur if o in plan)}; not in plan (stay) {sum(1 for o in cur if o not in plan)}; to move {len(todo)}; by stage {dict(order)}; daily {daily[0]}")
    res = {}; cnt = collections.Counter()
    STOP = os.path.join(OUT, "gp6_mover_stop"); EVERY = int(os.environ.get("GP6_RECHECK_EVERY", "1500")); EVERY_S = float(os.environ.get("GP6_RECHECK_S", "240")); lastref = [time.time()]; refreshing = [False]
    NLSET = [set(cur)]; since = [0]; rl = threading.Lock()
    def list_nl():
        ids = set(); sa = None
        while True:
            q = f"?location_id={LOC}&pipeline_id={PID}&pipeline_stage_id={NL}&status=open&limit=100" + (f"&startAfter={sa[0]}&startAfterId={sa[1]}" if sa else "")
            c, r = req("GET", "/opportunities/search", q=q)
            if c != 200: return None
            os_ = r.get("opportunities") or []
            ids.update(o["id"] for o in os_ if o.get("pipelineStageId") == NL)
            m = r.get("meta") or {}
            if len(os_) < 100 or not m.get("startAfterId"): return ids
            sa = (m["startAfter"], m["startAfterId"])
    def bg_refresh():
        while not stop.is_set():
            time.sleep(EVERY_S)
            if stop.is_set() or os.path.exists(STOP): return
            ids = list_nl()
            if ids is not None:
                with rl: NLSET[0] = ids
                log(f"refreshed New Lead set: {len(ids)} cards")
    threading.Thread(target=bg_refresh, daemon=True).start()
    def move(x):
        if stop.is_set() or os.path.exists(STOP): stop.set(); return x[0], x[1], "skipped"
        if daily[0] is not None and daily[0] < FLOOR: stop.set(); return x[0], x[1], "skipped"
        with rl: inside = x[0] in NLSET[0]
        if not inside:
            c, r = req("GET", f"/opportunities/{x[0]}")      # confirm individually before skipping
            if c != 200: return x[0], x[1], "skipped-readerr"
            if (r.get("opportunity") or {}).get("pipelineStageId") != NL: return x[0], x[1], "skipped-left-new-lead"
        c, _ = req("PUT", f"/opportunities/{x[0]}", {"pipelineStageId": x[1]})
        return x[0], x[1], c
    with cf.ThreadPoolExecutor(WORKERS) as ex:
        for i, (o, s, c) in enumerate(ex.map(move, todo), 1):
            res[o] = [s, c]; cnt[c] += 1
            if i % 2000 == 0: log(f"{i}/{len(todo)} {dict(cnt)} daily {daily[0]} {i / (time.time() - t0):.1f}/s")
    json.dump({"elapsed_s": round(time.time() - t0), "counts": {str(k): v for k, v in cnt.items()}, "daily_remaining": daily[0], "stopped_at_floor": stop.is_set(), "results": res}, open(os.path.join(OUT, "gp6_moves_result.json"), "w"))
    log(f"done {dict(cnt)} elapsed {time.time() - t0:.0f}s daily {daily[0]} floor_stop {stop.is_set()}")
if __name__ == "__main__": main()
