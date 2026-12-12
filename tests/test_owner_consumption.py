"""Offline tests for the panel's consumption by owner: config.json5's owners
(devices, initial_consumption_record), last_payment_date.json (read, written,
refused when malformed), the whole audit log counted since each owner's
payment, and the Pro-plan zł column.

  python3 tests/test_owner_consumption.py
"""
import json
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import rotator as R

PASS = 0


def check(name, cond):
    global PASS
    print(("ok  " if cond else "FAIL") + " " + name)
    if not cond:
        sys.exit(1)
    PASS += 1


FMT = "%Y-%m-%dT%H:%M:%S%z"
now = time.time()
DAY = 86400


def iso(ts):
    return time.strftime(FMT, time.localtime(ts))


def rec(ts, device, inp, model="claude-haiku-4-5"):
    return {"ts": iso(ts), "device": device, "model": model, "account": "a", "status": 200,
            "usage": {"input_tokens": inp, "output_tokens": 0,
                      "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0}}


def use_log(records):
    tmp = Path(tempfile.mkdtemp())
    R.AUDIT_PATH = tmp / "audit.jsonl"
    with R.AUDIT_PATH.open("w") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
        f.write("[1, 2]\n")  # JSON but no object: skipped, not a crash
    R._AUDIT_CACHE.reset()
    return R.aggregate_audit()


# --- owner_from_json: the record becomes a dataclass; bad entries warn, never stop ---
owner = R.owner_from_json("bob", {"devices": ["bob-pc"],
                                  "initial_consumption_record": {"usage": {}, "date": "2026-11-02"}})
check("record parsed into a Consumption_record",
      owner.initial_consumption_record == R.Consumption_record(usage={}, date="2026-11-02"))
check("record without a date is dropped", R.owner_from_json(
    "x", {"initial_consumption_record": {"usage": {}}}).initial_consumption_record is None)
check("record with a bad date is dropped", R.owner_from_json(
    "x", {"initial_consumption_record": {"usage": {}, "date": "soon"}}).initial_consumption_record is None)
check("null owner entry is an empty owner", R.owner_from_json("x", None) == R.Owner_config())
parsed = R.owner_from_json("x", {"initial_consumption_record": {
    "usage": {"claude-haiku-4-5": {"requests": 2, "output_tokens": 9}}, "date": "2026-11-02"}})
check("record usage parsed into Model_consumption, the key as its model",
      parsed.initial_consumption_record.usage
      == {"claude-haiku-4-5": R.Model_consumption(model="claude-haiku-4-5", requests=2, output_tokens=9)})
check("record whose model usage is no object is dropped", R.owner_from_json(
    "x", {"initial_consumption_record": {"usage": {"m": 5}, "date": "2026-11-02"}}).initial_consumption_record is None)

# --- last_payment_date.json: read, written pretty-printed, refused when malformed ---
R.LAST_PAYMENT_PATH = Path(tempfile.mkdtemp()) / "last_payment_date.json"
check("no file: no payments", R.read_last_payments() == {} and R.load_last_payments() == {})
R.save_last_payments({"alice": R.Last_payment(date="2026-11-01T12:00:00+01:00")})
check("saved pretty-printed, an object per owner",
      R.LAST_PAYMENT_PATH.read_text()
      == '{\n  "alice": {\n    "date": "2026-11-01T12:00:00+01:00"\n  }\n}\n')
check("read back", R.read_last_payments() == {"alice": R.Last_payment(date="2026-11-01T12:00:00+01:00")})
for bad in ('[1]', '{"alice": "2026-11-01"}', '{"alice": {}}', '{"alice": {"date": "soon"}}', '{"alice": '):
    R.LAST_PAYMENT_PATH.write_text(bad)
    try:
        R.read_last_payments()
        raised = False
    except ValueError:
        raised = True
    check(f"malformed file refused: {bad}", raised and R.load_last_payments() == {})

# --- aggregate: payment window, initial record, unlisted devices, old device names ---
MILLION_HAIKU = R.Model_consumption(model="claude-haiku-4-5", requests=3,
                                    input_tokens=1_000_000)  # $1 at haiku's input price
R.CFG.owners = {
    # paid 10 days ago; the record (5 days ago) replaces the log before it
    "alice": R.Owner_config(devices=["alice-pc", "alice-old-name"],
                            initial_consumption_record=R.Consumption_record(
                                usage={"claude-haiku-4-5": MILLION_HAIKU}, date=iso(now - 5 * DAY))),
    # paid 2 days ago, after the record: the record is out, the log counts from the payment
    "bob": R.Owner_config(devices=["bob-pc"],
                          initial_consumption_record=R.Consumption_record(
                              usage={"claude-haiku-4-5": MILLION_HAIKU}, date=iso(now - 3 * DAY))),
    "carol": R.Owner_config(devices=["carol-pc", "bob-pc"]),  # bob-pc is bob's already
}
R.LAST_PAYMENTS = {"alice": R.Last_payment(date=iso(now - 10 * DAY)),
                   "bob": R.Last_payment(date=iso(now - 2 * DAY))}
R.CFG.devices = {"alice-pc": "key-1", "bob-pc": "key-2", "dave-phone": "key-3"}
R.CFG.weekly_usd_limit = 300.0
R.CFG.pro_plan_pln = 89.99

agg = use_log([
    rec(now - 20 * DAY, "alice-old-name", 7),  # before alice's payment
    rec(now - 6 * DAY, "alice-pc", 11),        # after the payment, but before the record's date
    rec(now - 4 * DAY, "alice-old-name", 13),  # counted, under an old device name
    rec(now - 60, "alice-pc", 17),             # counted
    rec(now - 2.5 * DAY, "bob-pc", 19),        # before bob's payment
    rec(now - 1 * DAY, "bob-pc", 23),          # counted
    rec(now - 30 * DAY, "carol-pc", 29),       # carol has no payment date: everything counts
    rec(now - 30 * DAY, "dave-phone", 31),     # no owner lists it: (no owner)
])
owners = agg["by_owner"]
check("owners listed in config order, (no owner) last", list(owners) == ["alice", "bob", "carol", R.NO_OWNER])
check("alice: record + log since the record's date",
      owners["alice"]["input_tokens"] == 1_000_000 + 13 + 17 and owners["alice"]["requests"] == 3 + 2)
check("bob: log since the payment, record dated before it left out",
      owners["bob"]["input_tokens"] == 23 and owners["bob"]["requests"] == 1)
check("a device listed twice stays with its first owner", owners["carol"]["input_tokens"] == 29)
check("unlisted devices are (no owner)'s", owners[R.NO_OWNER]["input_tokens"] == 31)
check("since = the last payment's date", owners["bob"]["since"] == iso(now - 2 * DAY)
      and owners["carol"]["since"] is None and owners[R.NO_OWNER]["since"] is None)
alice_cost = R.Token_usage(model="claude-haiku-4-5", input_tokens=1_000_000 + 30).cost_usd
check("record priced like the log", abs(owners["alice"]["cost_usd"] - alice_cost) < 1e-9)
check("pro_plan_pln = $ / (52/12 * weekly limit) * plan price",
      abs(owners["alice"]["pro_plan_pln"] - alice_cost / (52 / 12 * 300.0) * 89.99) < 1e-9)
check("stats carry the plan price for the column title", agg["pro_plan_pln"] == 89.99)
check("24h tables still only the last day", agg["by_device"]["alice-pc"]["requests"] == 1)
check("device roster names each device's owner, (no owner) included",
      {name: d["owner"] for name, d in agg["devices"].items()}
      == {"alice-pc": "alice", "bob-pc": "bob", "dave-phone": R.NO_OWNER})

# --- payment_owners: who may mark payments done ---
R.CFG.payment_admins = None
check("no payment_admins: every device may, for every owner",
      R.payment_owners("dave-phone") == ["alice", "bob", "carol"])
R.CFG.payment_admins = ["alice"]
check("payment_admins: their devices may", R.payment_owners("alice-pc") == ["alice", "bob", "carol"])
check("payment_admins: other owners' devices may not", R.payment_owners("bob-pc") == [])
check("payment_admins: unlisted devices may not", R.payment_owners("dave-phone") == [])
R.CFG.payment_admins = None

# --- the cache: appended records add up; a rewritten log starts over ---
with R.AUDIT_PATH.open("a") as f:
    f.write(json.dumps(rec(now - 30, "bob-pc", 1000)) + "\n")
check("appended record added", R.aggregate_audit()["by_owner"]["bob"]["input_tokens"] == 1023)
check("a second view does not count twice", R.aggregate_audit()["by_owner"]["bob"]["input_tokens"] == 1023)
line = json.dumps(rec(now - 20, "bob-pc", 100000)) + "\n"
with R.AUDIT_PATH.open("a") as f:
    f.write(line[:20])  # an append in flight
check("a partial last line waits", R.aggregate_audit()["by_owner"]["bob"]["input_tokens"] == 1023)
with R.AUDIT_PATH.open("a") as f:
    f.write(line[20:])
check("the completed line counts once", R.aggregate_audit()["by_owner"]["bob"]["input_tokens"] == 101023)
R.AUDIT_PATH.write_text(json.dumps(rec(now - 10, "bob-pc", 5)) + "\n")
check("rewritten log rebuilds the sums", R.aggregate_audit()["by_owner"]["bob"]["input_tokens"] == 5)

# --- no owners configured: every device under "(no owner)", nothing else listed ---
R.CFG.owners = {}
R.LAST_PAYMENTS = {}
owners = use_log([rec(now - 60, "x-pc", 3)])["by_owner"]
check("no owners: one (no owner) row", list(owners) == [R.NO_OWNER] and owners[R.NO_OWNER]["input_tokens"] == 3)

print(f"\nall {PASS} checks passed")
