"""Offline tests for the C5 WAVV backstop (no network): WAVV disposition mapping, latest-call-wins, lookback/late
dispositions, idempotency, loan-stage protection, write cap. Run: python3 -m unittest discover -s tests -v"""
import os, sys, json, copy, shutil, tempfile, unittest, datetime as dt, urllib.parse
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

for _k in ("GHL_API_TOKEN", "NEXYS_API_KEY", "WAVV_API_KEY"): os.environ.setdefault(_k, "x")
import c5.sync as _s
STG = dict(_s.STG)

def ts(minutes_ago):
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(minutes=minutes_ago)).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"

class Fake:
    def __init__(self, calls, cards, single=None):
        self.calls = calls; self.cards = cards; self.single = single or {}; self.writes = []; self.reads = 0
    def __call__(self, url, method="GET", body=None, headers=None, tries=6):
        u = urllib.parse.urlparse(url); q = urllib.parse.parse_qs(u.query)
        if "api.wavv.com" in url:
            if u.path.startswith("/v3/calls/"):
                cid = u.path.split("/")[-1]
                return copy.deepcopy(self.single.get(cid) or {"_err": 404})
            after = q.get("startedAfter", ["0"])[0]
            return {"data": [copy.deepcopy(c) for c in self.calls if c["startedAt"] >= after], "nextCursor": None}
        if "nexys" in url: return {"data": [], "total": 0}
        self.reads += 1
        if u.path == "/opportunities/pipelines":
            return {"pipelines": [{"id": "YY0ImciSQ8wSPRuu9qLi", "stages": [{"id": v} for v in STG.values()]}]}
        if u.path == "/users/search": return {"users": []}
        if u.path == "/opportunities/search":
            if "contact_id" in q:
                c = self.cards.get(q["contact_id"][0])
                return {"opportunities": [dict(c, contactId=q["contact_id"][0])] if c else []}
            return {"opportunities": [], "meta": {}}
        if u.path == "/contacts/search": return {"contacts": []}
        if method in ("PUT", "POST", "DELETE"):
            self.writes.append((method, u.path, body)); return {}
        return {}

def call(i, contact, mins, disp, ended=True):
    return {"id": f"call-{i}", "contactId": contact, "direction": "outbound", "startedAt": ts(mins),
            "endedAt": ts(mins - 1) if ended else None, "disposition": disp}

def card(stage, status="open"):
    return {"id": f"opp-{stage}-{status}", "pipelineStageId": STG[stage], "status": status}

class T(unittest.TestCase):
    def run_sync(self, fake, state, dry=False, max_writes=600):
        tmp = tempfile.mkdtemp(); os.makedirs(os.path.join(tmp, "data"))
        json.dump(state, open(os.path.join(tmp, "data", "c5_state.json"), "w"))
        for k in ("GHL_API_TOKEN", "NEXYS_API_KEY", "WAVV_API_KEY"): os.environ[k] = "x"
        os.environ["DRY_RUN"] = "1" if dry else "0"; os.environ["C5_MAX_WRITES"] = str(max_writes)
        for m in [m for m in sys.modules if m.endswith("sync")]: del sys.modules[m]
        import c5.sync as sync
        sync.ROOT = tmp; sync.STATE_F = os.path.join(tmp, "data", "c5_state.json"); sync.SEED_F = os.path.join(tmp, "data", "seed.json")
        sync.OUT_D = os.path.join(tmp, "out"); os.makedirs(sync.OUT_D, exist_ok=True)
        sync._http = fake
        sync.main()
        summ = json.load(open(os.path.join(sync.OUT_D, "c5_summary.json")))
        st = json.load(open(sync.STATE_F))
        shutil.rmtree(tmp)
        return summ, st

    def base_state(self, cursor_min=120, ledger=None, att=None):
        w = {"att": att if att is not None else {"seed": [0, "", "", 0]}, "cursor": ts(cursor_min)}
        if ledger is not None: w["calls"] = ledger
        return {"loans": {}, "brokers": {}, "asserted": {}, "wavv": w, "baselined": True, "goLive": ts(10000)}

    def moves(self, summ):
        return {(p["opp"], p["from"], p["to"], p["why"]) for p in summ["wavv_move_plan"]}

    def test_mapping(self):
        cases = [("Interested", "New Lead", "Connected / Interested"), ("Appointment Set", "Attempting Contact", "Connected / Interested"),
                 ("Callback", "Nurture / Not Interested", "Callback"), ("Not Interested", "Attempting Contact", "Nurture / Not Interested"),
                 ("Bad Number", "New Lead", "Dead: Bad # / DNC"), ("Do Not Contact", "Callback", "Dead: Bad # / DNC"),
                 ("No Answer", "New Lead", "Attempting Contact"), ("Voice Message", "Emailed / Not Called", "Attempting Contact"),
                 ("Call Blocked", "New Lead", "Attempting Contact"), ("None", "New Lead", "Attempting Contact")]
        calls, cards = [], {}
        for n, (d, frm, to) in enumerate(cases):
            calls.append(call(n, f"c{n}", 10, d)); cards[f"c{n}"] = dict(card(frm), id=f"opp{n}")
        summ, st = self.run_sync(Fake(calls, cards), self.base_state())
        got = {p["opp"]: p["to"] for p in summ["wavv_move_plan"]}
        for n, (d, frm, to) in enumerate(cases): self.assertEqual(got.get(f"opp{n}"), to, d)

    def test_attempt_only_from_early_and_loan_protected(self):
        calls = [call(1, "a", 10, "No Answer"), call(2, "b", 10, "Interested"), call(3, "c", 10, "Bad Number")]
        cards = {"a": dict(card("Connected / Interested"), id="oa"), "b": dict(card("Active Loan"), id="ob"),
                 "c": dict(card("Funded", "won"), id="oc")}
        summ, st = self.run_sync(Fake(calls, cards), self.base_state())
        self.assertEqual(summ["wavv_move_plan"], [])

    def test_two_try_rule(self):
        calls = [call(1, "a", 30, "No Answer"), call(2, "a", 10, "Voice Message")]
        cards = {"a": dict(card("Attempting Contact"), id="oa")}
        summ, st = self.run_sync(Fake(calls, cards), self.base_state())
        self.assertEqual([p["to"] for p in summ["wavv_move_plan"]], ["Nurture / Not Interested"])
        self.assertEqual(st["wavv"]["att"]["a"][0], 2)

    def test_latest_call_wins_older_does_not_move_back(self):
        calls = [call(1, "a", 30, "Interested"), call(2, "a", 10, "No Answer")]
        cards = {"a": dict(card("Connected / Interested"), id="oa")}
        summ, st = self.run_sync(Fake(calls, cards), self.base_state())
        self.assertEqual(summ["wavv_move_plan"], [])

    def test_late_disposition_lookback(self):
        # run 1: call listed before it ended, no disposition -> pending, no move
        c1 = call(1, "a", 5, None, ended=False)
        cards = {"a": dict(card("New Lead"), id="oa")}
        summ1, st1 = self.run_sync(Fake([c1], cards), self.base_state())
        self.assertEqual(summ1["wavv_move_plan"], [])
        self.assertIn("call-1", st1["wavv"]["calls"])
        # run 2: cursor is now past the call; list no longer returns it; single-call GET shows Interested
        st1["wavv"]["cursor"] = ts(0)
        done = dict(c1, endedAt=ts(3), disposition="Interested")
        f = Fake([], cards, single={"call-1": done})
        summ2, st2 = self.run_sync(f, st1)
        self.assertEqual([p["to"] for p in summ2["wavv_move_plan"]], ["Connected / Interested"])
        self.assertEqual(summ2["counts"]["wavv_late_dispositions"], 1)
        # run 3: nothing new -> idempotent, no write
        summ3, st3 = self.run_sync(Fake([], cards, single={"call-1": done}), st2)
        self.assertEqual(summ3["wavv_move_plan"], [])

    def test_late_no_answer_counted_once(self):
        c1 = call(1, "a", 5, None, ended=False)
        cards = {"a": dict(card("New Lead"), id="oa")}
        _, st1 = self.run_sync(Fake([c1], cards), self.base_state(att={"a": [1, ts(500), ts(500), 1]}))
        done = dict(c1, endedAt=ts(3), disposition="No Answer")
        summ2, st2 = self.run_sync(Fake([done], cards), st1)
        self.assertEqual(st2["wavv"]["att"]["a"][0], 2)
        summ3, st3 = self.run_sync(Fake([done], cards), st2)
        self.assertEqual(st3["wavv"]["att"]["a"][0], 2)
        self.assertEqual([p["to"] for p in summ2["wavv_move_plan"]], ["Nurture / Not Interested"])

    def test_already_in_target_no_write(self):
        f = Fake([call(1, "a", 10, "Interested")], {"a": dict(card("Connected / Interested"), id="oa")})
        summ, st = self.run_sync(f, self.base_state())
        self.assertEqual(summ["wavv_move_plan"], []); self.assertEqual(f.writes, [])
        self.assertEqual(summ["counts"]["wavv_already_in_target_stage"], 1)

    def test_baseline_history_not_replayed(self):
        # first ledger run: a dispositioned call older than the cursor (within lookback) must not be acted on
        calls = [call(1, "a", 150, "Interested"), call(2, "b", 10, "Interested")]   # a: before cursor (60) - 45 min lookback
        cards = {"a": dict(card("New Lead"), id="oa"), "b": dict(card("New Lead"), id="ob")}
        summ, st = self.run_sync(Fake(calls, cards), self.base_state(cursor_min=60))
        self.assertEqual([p["opp"] for p in summ["wavv_move_plan"]], ["ob"])

    def test_baseline_recent_pre_cursor_call_is_eligible(self):
        calls = [call(1, "a", 30, "Interested")]          # started 30 min ago, before the cursor (20 min ago)
        cards = {"a": dict(card("New Lead"), id="oa")}
        summ, st = self.run_sync(Fake(calls, cards), self.base_state(cursor_min=20))
        self.assertEqual([p["opp"] for p in summ["wavv_move_plan"]], ["oa"])

    def test_unevaluated_entry_outside_window_is_refetched(self):
        c1 = call(1, "a", 100, "Interested")              # older than cursor - lookback
        cards = {"a": dict(card("New Lead"), id="oa")}
        st = self.base_state(cursor_min=10, ledger={"call-1": [c1["startedAt"], "interested", 0, "a", 0]})
        summ, st2 = self.run_sync(Fake([], cards, single={"call-1": c1}), st)
        self.assertEqual([p["to"] for p in summ["wavv_move_plan"]], ["Connected / Interested"])
        self.assertEqual(st2["wavv"]["calls"]["call-1"][4], 1)
        summ3, _ = self.run_sync(Fake([], cards, single={"call-1": c1}), st2)
        self.assertEqual(summ3["wavv_move_plan"], [])

    def test_dry_run_does_not_mark_evaluated(self):
        calls = [call(1, "a", 10, "Interested")]
        cards = {"a": dict(card("New Lead"), id="oa")}
        summ, st = self.run_sync(Fake(calls, cards), self.base_state(), dry=True)
        self.assertEqual(len(summ["wavv_move_plan"]), 1)
        self.assertNotIn("calls", st["wavv"])          # dry run: state not saved

    def test_write_cap_defers(self):
        calls = [call(1, "a", 10, "Interested")]
        cards = {"a": dict(card("New Lead"), id="oa")}
        summ, st = self.run_sync(Fake(calls, cards), self.base_state(), max_writes=0)
        self.assertEqual(summ["wavv_move_plan"], [])
        self.assertEqual(st["wavv"]["calls"]["call-1"][4], 0)   # retried next run

if __name__ == "__main__":
    unittest.main()
