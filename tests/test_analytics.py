"""Offline tests for claude-rotate analytics: SSE usage capture, pricing,
cost math, and aggregate_audit rollups/alerts/roster."""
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


# --- usage_from_sse: max-accumulate across events, ignore junk ---
sink = {}
sse = (
    'event: message_start\n'
    'data: {"message": {"usage": {"input_tokens": 10, "output_tokens": 1, "cache_read_input_tokens": 200}}}\n\n'
    'event: message_delta\n'
    'data: {"usage": {"output_tokens": 42}}\n\n'
    'data: {broken json with "usage" inside}\n'
    'data: [DONE]\n'
)
R.usage_from_sse(sse, sink)
check("sse captures input_tokens", sink.get("input_tokens") == 10)
check("sse max-accumulates output_tokens", sink.get("output_tokens") == 42)
check("sse captures cache reads", sink.get("cache_read_input_tokens") == 200)
sink = {}
R.usage_from_sse('data: {"message": {"usage": {"cache_creation_input_tokens": 30, "cache_creation": '
                 '{"ephemeral_5m_input_tokens": 10, "ephemeral_1h_input_tokens": 20}}}}\n', sink)
check("sse captures the 5-minute cache writes", sink.get("cache_creation_5m_input_tokens") == 10)

# --- summarize_usage ---
check("summarize None → None", R.summarize_usage(None) is None)
check("summarize fills zeros", R.summarize_usage({"input_tokens": 5}) == {
    "input_tokens": 5, "output_tokens": 0,
    "cache_read_input_tokens": 0, "cache_creation_input_tokens": 0,
    "cache_creation_5m_input_tokens": 0})
check("summarize flattens cache_creation's 5-minute writes",
      R.summarize_usage({"cache_creation_input_tokens": 7,
                         "cache_creation": {"ephemeral_5m_input_tokens": 3, "ephemeral_1h_input_tokens": 4}})
      == {"input_tokens": 0, "output_tokens": 0, "cache_read_input_tokens": 0,
          "cache_creation_input_tokens": 7, "cache_creation_5m_input_tokens": 3})

# --- price_for: first substring match, cache-hit price, default ---
check("opus priced, cache hit 0.1x", R.price_for("claude-opus-5") == (5.0, 25.0, 0.5))
check("a version before its family", R.price_for("claude-opus-5-5") == (4.0, 20.0, 0.2))
check("sonnet 5.5 before sonnet 5", R.price_for("claude-sonnet-5-5") == (2.0, 10.0, 0.1)
      and R.price_for("claude-sonnet-5") == (2.0, 10.0, 0.2))
p_in, p_out, p_hit = R.price_for("claude-sonnet-4-5-20250929")
check("older sonnet at the family price", (p_in, p_out) == (3.0, 15.0) and abs(p_hit - 0.3) < 1e-12)
check("fable priced", R.price_for("claude-fable-5") == (10.0, 50.0, 1.0)
      and R.price_for("claude-fable-5-2") == (8.0, 40.0, 0.2))
check("haiku 5.5 short prompt at its base price", R.price_for("claude-haiku-5-5", 100_000)[:2] == (0.10, 0.50))
check("haiku 5.5 long prompt at its long-prompt price", R.price_for("claude-haiku-5-5", 100_001) == (0.50, 2.50, 0.05))
check("unknown prompt size at the base price", R.price_for("claude-haiku-5-5")[:2] == (0.10, 0.50))
check("a long prompt on another model at its base price", R.price_for("claude-opus-5-5", 900_000) == (4.0, 20.0, 0.2))
check("unknown model → default", R.price_for("weird-model-9")[:2] == tuple(R.DEFAULT_PRICE))
check("None model → default", R.price_for(None)[:2] == tuple(R.DEFAULT_PRICE))

# --- Token_usage.cost_usd: in + out + cache hit + cache write 1.25x (5m) / 2x (1h) ---
u = R.Token_usage(model="claude-opus-5", input_tokens=1_000_000, output_tokens=1_000_000,
                  cache_read_input_tokens=1_000_000, cache_creation_input_tokens=1_000_000)
# opus: 5 + 25 + 0.5 + 10 (writes not reported as 5-minute are 1-hour ones)
check("cost_usd math (opus)", abs(u.cost_usd - 40.5) < 1e-9)
u.cache_creation_5m_input_tokens = 400_000
# 5 + 25 + 0.5 + 0.4 * 6.25 + 0.6 * 10
check("cost_usd splits 5-minute and 1-hour writes", abs(u.cost_usd - 39.0) < 1e-9)
u.cache_creation_5m_input_tokens = 5_000_000
check("cost_usd caps the 5-minute writes at all writes", abs(u.cost_usd - 36.75) < 1e-9)
u = R.Token_usage(model="claude-opus-5-5", cache_read_input_tokens=1_000_000)
check("cost_usd at the model's own cache-hit price", abs(u.cost_usd - 0.2) < 1e-9)
u = R.Token_usage(model="claude-haiku-5-5", input_tokens=1_000, cache_read_input_tokens=99_001,
                  output_tokens=1_000_000)
# a prompt of 1,000 + 99,001 = 100,001 tokens: 0.001 * 0.50 + 0.099001 * 0.05 + 2.50
check("cost_usd of a long prompt at the long-prompt price",
      abs(u.cost_usd - (0.001 * 0.50 + 0.099001 * 0.05 + 2.50)) < 1e-9)
m = R.Model_consumption(model="claude-haiku-5-5", input_tokens=1_000, cache_read_input_tokens=99_001,
                        output_tokens=1_000_000, requests=3)
check("a Model_consumption sums requests: never a long-prompt price",
      m.request_prompt_tokens is None and abs(m.cost_usd - (0.001 * 0.10 + 0.099001 * 0.01 + 0.50)) < 1e-9)
check("cost_usd of empty usage is 0", R.Token_usage(model="claude-opus-5").cost_usd == 0.0)
check("cost_usd without a model at the default price",
      abs(R.Token_usage(input_tokens=1_000_000).cost_usd - R.DEFAULT_PRICE[0]) < 1e-9)

# --- long_prompt_prices_from_json: entries as dataclasses, a malformed one dropped ---
parsed = R.long_prompt_prices_from_json({"haiku-5-5": {"over_tokens": 100_000, "price": [0.5, 2.5]},
                                         "broken": {"price": [1.0, 2.0]}, "not-an-object": 5})
check("long-prompt prices parsed, malformed entries dropped",
      parsed == {"haiku-5-5": R.Long_prompt_price(over_tokens=100_000, price=[0.5, 2.5])})

# --- Token_usage.from_api: missing or null counts are 0, other keys dropped ---
check("from_api fills zeros and drops extras",
      R.Token_usage.from_api({"input_tokens": 5, "cache_read_input_tokens": None, "service_tier": "x"},
                             "claude-opus-5")
      == R.Token_usage(model="claude-opus-5", input_tokens=5))
check("from_api reads an audit record's flat 5-minute count",
      R.Token_usage.from_api({"cache_creation_5m_input_tokens": 4}, None).cache_creation_5m_input_tokens == 4)
check("summarize_usage leaves the model out", "model" not in R.summarize_usage({"input_tokens": 5}))

# --- aggregate_audit: rollups, window cut-off, alerts, roster ---
tmp = Path(tempfile.mkdtemp())
R.AUDIT_PATH = tmp / "audit.jsonl"
R.CFG.devices = {"laptop": "key-laptop-abcd", "ci-box": "key-ci-efgh", "idle-dev": "key-idle-ijkl"}
R.ACCOUNTS = {"a": R.Account_config(name="a", token=""), "b": R.Account_config(name="b", token="")}
R.STATE = R.State(active_account="a",
                  accounts={"a": R.Account(util_5h=0.85, reset_5h=time.time() + 3600), "b": R.Account()})

FMT = "%Y-%m-%dT%H:%M:%S%z"
now = time.time()


def rec(ts, device, model, account, inp=0, out=0, cr=0, cw=0):
    return {"ts": time.strftime(FMT, time.localtime(ts)), "device": device,
            "model": model, "account": account, "status": 200,
            "usage": {"input_tokens": inp, "output_tokens": out,
                      "cache_read_input_tokens": cr, "cache_creation_input_tokens": cw}}


records = [
    rec(now - 60, "laptop", "claude-opus-5", "a", inp=1000, out=500),        # last hour, expensive
    rec(now - 7200, "laptop", "claude-haiku-4-5", "a", inp=2000, out=100),   # today, outside hour
    rec(now - 90000, "laptop", "claude-opus-5", "a", inp=9999, out=9999),    # >24h → excluded
    rec(now - 120, "ci-box", "claude-sonnet-5", "b", inp=6_000_000, out=10), # token/hour alert
]
with R.AUDIT_PATH.open("w") as f:
    for r in records:
        f.write(json.dumps(r) + "\n")
    f.write("not json\n")  # must be skipped, not crash

agg = R.aggregate_audit()

check("old record excluded from device rollup",
      agg["by_device"]["laptop"]["requests"] == 2)
check("device rollup sums tokens",
      agg["by_device"]["laptop"]["input_tokens"] == 3000)
check("model rollup present", agg["by_model"]["claude-opus-5"]["requests"] == 1)
check("account rollup present", agg["by_account"]["b"]["requests"] == 1)
check("cost accumulated", agg["by_device"]["laptop"]["cost_usd"] > 0)

alert_texts = " | ".join(a["text"] for a in agg["alerts"])
check("token/hour alert fires", "ci-box" in alert_texts and "6,000,010" in alert_texts)
check("expensive-model alert fires", "laptop / claude-opus-5" in alert_texts)
check("util warn alert fires", "a 5h window at 85%" in alert_texts)

devs = agg["devices"]
check("roster covers idle device too", "idle-dev" in devs)
check("recent device online", devs["laptop"]["online"] is True)
check("idle device offline, never seen",
      devs["idle-dev"]["online"] is False and devs["idle-dev"]["last_seen_min"] is None)
check("roster last-hour counters", devs["ci-box"]["req_1h"] == 1
      and devs["ci-box"]["tokens_1h"] == 6_000_010)
check("roster reveals no part of any device key",
      "abcd" not in json.dumps(devs, ensure_ascii=False))
check("roster last model/account", devs["laptop"]["last_model"] == "claude-opus-5"
      and devs["laptop"]["last_account"] == "a")

# A device whose only record is older than the 24h window is still seen.
R.CFG.devices["old-pc"] = "key-old-mnop"
with R.AUDIT_PATH.open("a") as f:
    f.write(json.dumps(rec(now - 3 * 86400, "old-pc", "claude-haiku-4-5", "b", inp=5)) + "\n")
devs = R.aggregate_audit()["devices"]
check("device seen only before the 24h window: last seen kept",
      devs["old-pc"]["online"] is False and devs["old-pc"]["last_seen_min"] == round(3 * 86400 / 60)
      and devs["old-pc"]["last_model"] == "claude-haiku-4-5" and devs["old-pc"]["last_account"] == "b")
check("...and left out of the 24h tables", "old-pc" not in R.aggregate_audit()["by_device"])
check("device with no record at all: never seen", devs["idle-dev"]["last_seen_min"] is None)

print(f"\nall {PASS} checks passed")
