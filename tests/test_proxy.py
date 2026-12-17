"""End-to-end tests for the claude-rotate HTTP layer against a mocked
Anthropic upstream (httpx.MockTransport) via the real ASGI app:

auth and the wrong-key block, header rewriting, SSE relay, quota-429 rotate+retry, burst-429 pacing,
429 passthrough when hold is off, hold-until-reset, and the admin endpoints.
"""
import asyncio
import contextlib
import gzip
import io
import json
import sys
import tempfile
import time
from pathlib import Path

import httpx

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import rotator as R

PASS = 0


def check(name, cond):
    global PASS
    print(("ok  " if cond else "FAIL") + " " + name)
    if not cond:
        sys.exit(1)
    PASS += 1


# --- harness -----------------------------------------------------------------
tmp = Path(tempfile.mkdtemp())
R.AUDIT_PATH = tmp / "audit.jsonl"
R.save_state = lambda: None
R.ACCOUNTS = {"a": R.Account_config(name="a", token="tok-a"), "b": R.Account_config(name="b", token="tok-b")}
R.DEVICE_BY_KEY = {"devkey-1": "laptop"}
R.CFG.devices = {"laptop": "devkey-1"}
R.THRESHOLD, R.THRESHOLD_7D = 0.8, 0.98
R.STRATEGY, R.COOLDOWN_S, R.SWITCH_MARGIN, R.CF_MARGIN_S = "consume-first", 300, 0.05, 3600
R.HOLD_MAX_S = 0
R.WRONG_KEY_BLOCK_S = 0  # on only in section 2c, so a wrong key elsewhere blocks nothing


def fresh_state(active="a", accounts=None):
    R.STATE = R.State(active_account=active, accounts=accounts or {})
    R.AUDIT_PATH.write_text("")


def unified(u5="0.5", u7="0.2", status="allowed", **extra):
    now = time.time()
    h = {"anthropic-ratelimit-unified-5h-utilization": u5,
         "anthropic-ratelimit-unified-7d-utilization": u7,
         "anthropic-ratelimit-unified-5h-reset": str(now + 3600),
         "anthropic-ratelimit-unified-7d-reset": str(now + 86400),
         "anthropic-ratelimit-unified-status": status}
    h.update(extra)
    return h


def use_upstream(handler):
    R.client = httpx.AsyncClient(transport=httpx.MockTransport(handler),
                                 base_url=R.UPSTREAM, timeout=30.0)


def call(path="/v1/messages", key="devkey-1", body=None, headers=None, method="POST",
         address="127.0.0.1"):
    async def _go():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=R.app, client=(address, 123)),
                                     base_url="http://proxy", timeout=30.0) as ac:
            hdrs = {"authorization": f"Bearer {key}"} if key else {}
            hdrs.update(headers or {})
            content = json.dumps(body or {"model": "claude-opus-5", "messages": []})
            return await ac.request(method, path, content=content, headers=hdrs)
    return asyncio.run(_go())


def audit_recs():
    return [json.loads(l) for l in R.AUDIT_PATH.read_text().splitlines() if l.strip()]


# --- 1. auth -----------------------------------------------------------------
fresh_state()
use_upstream(lambda req: httpx.Response(200))
r = call(key="wrong-key")
check("unknown device key → 401", r.status_code == 401
      and r.json()["error"]["type"] == "authentication_error")
check("401 without any credentials", call(key=None).status_code == 401)

# --- 2. transparent forwarding + header rewriting ----------------------------
fresh_state()
seen = {}


def ok_handler(req):
    seen["auth"] = req.headers.get("authorization")
    seen["accept-encoding"] = req.headers.get("accept-encoding")
    seen["x-api-key"] = req.headers.get("x-api-key")
    seen["beta"] = req.headers.get("anthropic-beta")
    # Genuinely gzipped body so the proxy-side httpx auto-decompresses and the
    # stale content-encoding header must be dropped (load-bearing fact #2).
    body = gzip.compress(json.dumps({"usage": {"input_tokens": 7, "output_tokens": 3}}).encode())
    return httpx.Response(200, content=body,
                          headers={**unified(), "content-encoding": "gzip",
                                   "content-type": "application/json"})


use_upstream(ok_handler)
r = call(headers={"x-api-key": "should-be-dropped", "anthropic-beta": "oauth-2025-04-20",
                  "x-claude-code-session-id": "session-1"})
check("success passes through", r.status_code == 200)
check("device key swapped for account token", seen["auth"] == "Bearer tok-a")
check("accept-encoding forced to identity", seen["accept-encoding"] == "identity")
check("x-api-key stripped", seen["x-api-key"] is None)
check("client anthropic-beta preserved", seen["beta"] == "oauth-2025-04-20")
check("content-encoding dropped from response", "content-encoding" not in r.headers)
check("state updated from unified headers",
      R.STATE.accounts["a"].util_5h == 0.5 and R.STATE.accounts["a"].util_7d == 0.2)
recs = audit_recs()
check("audit written with usage + device + account",
      recs and recs[-1]["device"] == "laptop" and recs[-1]["account"] == "a"
      and recs[-1]["usage"]["input_tokens"] == 7 and recs[-1]["model"] == "claude-opus-5")
check("audit records Claude Code's session id", recs[-1].get("session_id") == "session-1")
check("audit records both windows' utilization, resets and status",
      recs[-1]["util_5h"] == "0.5" and recs[-1]["util_7d"] == "0.2"
      and float(recs[-1]["reset_5h"]) > time.time() and float(recs[-1]["reset_7d"]) > time.time()
      and recs[-1]["ratelimit_status"] == "allowed")

# --- 2b. device key in x-rotate-device-key, the client's own login as bearer --
fresh_state()
seen.clear()


def header_handler(req):
    seen["auth"] = req.headers.get("authorization")
    seen["device-header"] = req.headers.get("x-rotate-device-key")
    return httpx.Response(200, json={"usage": {"input_tokens": 1, "output_tokens": 1}},
                          headers=unified())


use_upstream(header_handler)
r = call(key="sk-ant-oat01-the-clients-own-login", headers={"x-rotate-device-key": "devkey-1"})
check("device key header authenticates despite a foreign bearer", r.status_code == 200)
check("client's own login swapped for account token", seen["auth"] == "Bearer tok-a")
check("device key header not forwarded upstream", seen["device-header"] is None)
check("audit names the header's device", audit_recs()[-1]["device"] == "laptop")
check("unknown device key header → 401 even with a known bearer",
      call(headers={"x-rotate-device-key": "wrong-key"}).status_code == 401)

# --- 2c. a wrong key blocks its address for a while; a missing key does not --
fresh_state()
use_upstream(header_handler)
R.WRONG_KEY_BLOCK_S = 10.0
R.BLOCKED_UNTIL.clear()
check("no key at all → 401 without a block", call(key=None).status_code == 401 and not R.BLOCKED_UNTIL)
log = io.StringIO()
with contextlib.redirect_stderr(log):
    r = call(key="wrong-secret-key")
check("wrong key → the usual 401 body", r.status_code == 401
      and r.json()["error"]["type"] == "authentication_error")
check("wrong key blocks its address", R.BLOCKED_UNTIL.get("127.0.0.1", 0) > time.time() + 9)
check("wrong key logged with address and place, never the key itself",
      "127.0.0.1" in log.getvalue() and "bearer" in log.getvalue()
      and "wrong-secret-key" not in log.getvalue())
r = call()
check("blocked address: even a right key gets a bare 401", r.status_code == 401 and r.content == b"")
check("blocked address: every route refused", call(path="/rotate/panel/panel.css", key=None,
                                                   method="GET").status_code == 401)
check("blocked requests do not extend the block", R.BLOCKED_UNTIL["127.0.0.1"] < time.time() + 10)
check("other addresses unaffected", call(address="10.0.0.2").status_code == 200)
R.BLOCKED_UNTIL["127.0.0.1"] = time.time() - 1
check("block over → the right key works again", call().status_code == 200)
R.BLOCKED_UNTIL.clear()
R.WRONG_KEY_BLOCK_S = 0

# --- 3. SSE relay ------------------------------------------------------------
fresh_state()
SSE = ('event: message_start\n'
       'data: {"message": {"usage": {"input_tokens": 11, "output_tokens": 1}}}\n\n'
       'event: message_delta\n'
       'data: {"usage": {"output_tokens": 33}}\n\n')
use_upstream(lambda req: httpx.Response(
    200, content=SSE.encode(),
    headers={**unified(), "content-type": "text/event-stream"}))
r = call()
check("SSE body relayed untouched", r.text == SSE)
recs = audit_recs()
check("SSE usage captured to audit",
      recs and recs[-1]["usage"] == {"input_tokens": 11, "output_tokens": 33,
                                     "cache_read_input_tokens": 0,
                                     "cache_creation_input_tokens": 0,
                                     "cache_creation_5m_input_tokens": 0})
check("SSE audit records the 7d utilization too", recs[-1]["util_7d"] == "0.2")

# --- 4. quota 429 → rotate → transparent retry -------------------------------
fresh_state("a", {"b": R.Account(util_5h=0.1, util_7d=0.1)})
calls = []


def quota_handler(req):
    calls.append(req.headers["authorization"])
    if req.headers["authorization"] == "Bearer tok-a":
        return httpx.Response(429, json={"error": "limit"},
                              headers=unified(u5="1.0", status="rejected"))
    return httpx.Response(200, json={"usage": {"input_tokens": 1, "output_tokens": 1}},
                          headers=unified(u5="0.1"))


use_upstream(quota_handler)
r = call()
check("quota 429 hidden from client, retry succeeds", r.status_code == 200)
check("retry rode the next account", calls == ["Bearer tok-a", "Bearer tok-b"])
check("active account rotated", R.STATE.active_account == "b")
recs = audit_recs()
check("audit records final account + retry count",
      recs[-1]["account"] == "b" and recs[-1]["retries"] == 1 and recs[-1]["status"] == 200)

# --- 5. burst 429 → pace same account, no rotation ---------------------------
fresh_state("a", {"a": R.Account(util_5h=0.3, util_7d=0.1), "b": R.Account(util_5h=0.0)})
calls = []


def burst_handler(req):
    calls.append(req.headers["authorization"])
    if len(calls) == 1:
        return httpx.Response(429, json={"error": "burst"},
                              headers={**unified(u5="0.3"), "retry-after": "1"})
    return httpx.Response(200, json={"usage": {"input_tokens": 1, "output_tokens": 1}},
                          headers=unified(u5="0.3"))


use_upstream(burst_handler)
t0 = time.time()
r = call()
elapsed = time.time() - t0
check("burst 429 hidden from client", r.status_code == 200)
check("burst retried on the SAME account", calls == ["Bearer tok-a", "Bearer tok-a"])
check("no rotation on burst", R.STATE.active_account == "a")
check("pace honored (~retry-after)", 0.9 <= elapsed < 5)

# --- 6. every account spent, hold off → 429 passthrough ----------------------
now = time.time()
spent = {"a": R.Account(util_5h=1.0, reset_5h=now + 100),
         "b": R.Account(util_5h=1.0, reset_5h=now + 2000)}
fresh_state("a", dict(spent))
R.HOLD_MAX_S = 0
# Pin the active account's reset as the soonest so pick_account's fallback
# stays on it → "exhausted" (not a bounce to the other spent account).
use_upstream(lambda req: httpx.Response(429, json={"error": "limit"},
                                        headers=unified(
                                            u5="1.0", status="rejected",
                                            **{"anthropic-ratelimit-unified-5h-reset": str(now + 100)})))
r = call()
check("all spent + hold off → 429 passthrough", r.status_code == 429)
check("audit records the 429", audit_recs()[-1]["status"] == 429)

# --- 7. every account spent, hold on → wait for reset, then succeed ----------
now = time.time()
fresh_state("a", {"a": R.Account(util_5h=1.0, reset_5h=now + 100),
                  "b": R.Account(util_5h=1.0, reset_5h=now + 2000)})
R.HOLD_MAX_S = 2  # deadline caps the wait so the test stays fast
calls = []


def hold_handler(req):
    calls.append(1)
    if len(calls) == 1:
        # Keep the active account's reset the soonest (see scenario 6) so the
        # verdict is "exhausted" and the hold path actually engages.
        return httpx.Response(429, json={"error": "limit"},
                              headers=unified(
                                  u5="1.0", status="rejected",
                                  **{"anthropic-ratelimit-unified-5h-reset": str(now + 100)}))
    return httpx.Response(200, json={"usage": {"input_tokens": 1, "output_tokens": 1}},
                          headers=unified(u5="0.0"))


use_upstream(hold_handler)
t0 = time.time()
r = call()
elapsed = time.time() - t0
check("held request eventually succeeds", r.status_code == 200 and len(calls) == 2)
check("hold waited for the deadline window", 1.5 <= elapsed < 10)
check("hold event recorded", any(e.type == "hold" for e in R.STATE.events))
R.HOLD_MAX_S = 0

# --- 8. admin endpoints ------------------------------------------------------
fresh_state()
check("status needs auth", call(path="/rotate/status", key="nope", method="GET").status_code == 401)
r = call(path="/rotate/status", method="GET")
check("status shape", r.status_code == 200 and r.json()["strategy"] == "consume-first"
      and "accounts" in r.json())
check("status auth via ?key=", call(path="/rotate/status?key=devkey-1", key=None,
                                    method="GET").status_code == 200)
fresh_state(accounts={"a": R.Account(util_7d=0.8, reset_7d=time.time() - 3600)})
a = call(path="/rotate/status", method="GET").json()["accounts"]["a"]
check("status rolls a passed weekly reset forward",
      a["reset_7d"] > time.time() and 166 <= a["reset_7d_in_h"] <= 167 and a["effective_util_7d"] == 0)
r = call(path="/rotate/stats", method="GET")
check("stats returns rollups", r.status_code == 200 and "by_device" in r.json())
r = call(path="/rotate/panel?key=devkey-1", key=None, method="GET")
check("panel serves html", r.status_code == 200 and "text/html" in r.headers["content-type"])
check("panel needs auth", call(path="/rotate/panel", key=None, method="GET").status_code == 401)
r = call(path="/rotate/panel/panel.css", key=None, method="GET")
check("panel css served", r.status_code == 200 and "text/css" in r.headers["content-type"])
r = call(path="/rotate/panel/panel.js", key=None, method="GET")
check("panel js served", r.status_code == 200 and "javascript" in r.headers["content-type"]
      and "function refresh" in r.text)
r = call(path="/rotate/panel/favicon.svg", key=None, method="GET")
check("panel icon served", r.status_code == 200 and "image/svg+xml" in r.headers["content-type"]
      and "<svg" in r.text)
check("panel page and assets sent with no-cache",
      all(call(path=p, key=None, method="GET").headers.get("cache-control") == "no-cache"
          for p in ("/rotate/panel?key=devkey-1", "/rotate/panel/panel.css", "/rotate/panel/panel.js",
                    "/rotate/panel/favicon.svg")))
check("panel assets whitelisted", call(path="/rotate/panel/panel.html", key=None,
                                       method="GET").status_code == 404)

# --- 9. pin endpoints --------------------------------------------------------
fresh_state("a", {"a": R.Account(util_5h=0.2), "b": R.Account(util_5h=0.1)})
check("pin needs auth", call(path="/rotate/pin?account=b", key="nope").status_code == 401)
check("pin of an unknown account → 404", call(path="/rotate/pin?account=zz").status_code == 404)
r = call(path="/rotate/pin?account=b")
check("pin switches at once", r.status_code == 200 and r.json()["previous_account"] == "a"
      and R.STATE.active_account == "b" and R.STATE.pinned_account == "b")
check("pin recorded as a switch naming the device",
      R.STATE.events[-1].type == "switch" and R.STATE.events[-1].reason == "pinned by laptop")
check("status shows the pin", call(path="/rotate/status", method="GET").json()["pinned_account"] == "b")
calls = []
use_upstream(quota_handler)  # tok-b answers 200
r = call()
check("requests ride the pinned account", r.status_code == 200 and calls == ["Bearer tok-b"])
R.STATE.accounts["a"].util_5h = 0.9
check("an unusable account cannot be pinned → 409",
      call(path="/rotate/pin?account=a").status_code == 409 and R.STATE.pinned_account == "b")
r = call(path="/rotate/pin", method="DELETE")
check("release", r.status_code == 200 and r.json()["released"] == "b"
      and R.STATE.pinned_account is None and R.STATE.active_account == "b")
check("release with no pin is no error",
      call(path="/rotate/pin", method="DELETE").json()["released"] is None)
R.PIN_DEVICES = ["phone"]
check("a device outside pin_devices → 403",
      call(path="/rotate/pin?account=a").status_code == 403
      and call(path="/rotate/pin", method="DELETE").status_code == 403)
R.PIN_DEVICES = None

# --- 9b. payment endpoint ------------------------------------------------------
R.LAST_PAYMENT_PATH = tmp / "last_payment_date.json"
R.LAST_PAYMENTS = {}
R.CFG.owners = {"me": R.Owner_config(devices=["laptop"]), "friend": R.Owner_config(devices=["friend-pc"])}
R.CFG.payment_admins = ["me"]
R.AUDIT_PATH.write_text("")
check("payment needs auth", call(path="/rotate/payment?owner=friend", key="nope").status_code == 401)
check("payment of an unknown owner → 404", call(path="/rotate/payment?owner=zz").status_code == 404)
stats = call(path="/rotate/stats", method="GET").json()
check("stats name the owners this device may mark paid", stats["payment_owners"] == ["me", "friend"]
      and stats["by_owner"]["friend"]["since"] is None)
r = call(path="/rotate/payment?owner=friend")
paid = r.json()["date"]
check("payment marked done now", r.status_code == 200 and r.json()["previous_date"] is None
      and abs(R.parse_iso_ts(paid) - time.time()) < 5)
check("payment written to last_payment_date.json",
      json.loads(R.LAST_PAYMENT_PATH.read_text()) == {"friend": {"date": paid}})
check("panel counts from the payment at once",
      call(path="/rotate/stats", method="GET").json()["by_owner"]["friend"]["since"] == paid)
check("a second payment names the previous one",
      call(path="/rotate/payment?owner=friend").json()["previous_date"] == paid)
R.LAST_PAYMENT_PATH.write_text("{broken")
check("an unreadable file → 500, left as it is",
      call(path="/rotate/payment?owner=me").status_code == 500 and R.LAST_PAYMENT_PATH.read_text() == "{broken")
R.CFG.payment_admins = ["friend"]
check("a device outside payment_admins → 403",
      call(path="/rotate/payment?owner=me").status_code == 403
      and call(path="/rotate/stats", method="GET").json()["payment_owners"] == [])
R.CFG.payment_admins = None
R.CFG.owners = {}
R.LAST_PAYMENTS = {}

# --- 10. warm prompt caches ----------------------------------------------------
fresh_state("a", {"a": R.Account(util_5h=0.2), "b": R.Account(util_5h=0.1)})
R.WARM_CACHE_HOLD_MAX_S, R.WARM_CACHE_MIN_TOKENS = 3600, 20000
cached_body = {"model": "claude-opus-5", "messages": [],
               "system": [{"type": "text", "text": "s",
                           "cache_control": {"type": "ephemeral", "ttl": "1h"}}]}
use_upstream(lambda req: httpx.Response(200, json={"usage": {
    "input_tokens": 2, "output_tokens": 9, "cache_read_input_tokens": 50000,
    "cache_creation_input_tokens": 4000}}, headers=unified()))
call(body=cached_body, headers={"x-claude-code-session-id": "session-w"})
cache = R.STATE.warm_caches.get("session-w claude-opus-5")
check("a reply records its session's warm cache",
      cache is not None and cache.cached_tokens == 54000 and cache.ttl_s == 3600
      and cache.account == "a" and cache.device == "laptop")
call(headers={"x-claude-code-session-id": "session-x"})  # no cache_control breakpoint
check("a request without a breakpoint records no cache", len(R.STATE.warm_caches) == 1)
st = call(path="/rotate/status", method="GET").json()
check("status lists the warm cache as holding",
      [(c["session_id"], c["holds"]) for c in st["warm_caches"]] == [("session-w", True)]
      and 3590 <= st["warm_caches"][0]["expires_in_s"] <= 3600
      and st["warm_cache_hold_max_s"] == 3600 and st["cache_hold_since"] is None)
r = call(path="/rotate/panel/panel.js", key=None, method="GET")
check("panel shows the warm caches", "warm_caches" in r.text)

# --- 10b. skipping a cache hold -------------------------------------------------
check("no held switch → 409", call(path="/rotate/cache_hold", method="DELETE").status_code == 409
      and R.STATE.active_account == "a")
# b's week resets sooner: consume-first wants b, and the cache on a held that switch
R.STATE.accounts["a"].reset_7d = time.time() + 500000
R.STATE.accounts["b"].reset_7d = time.time() + 100000
R.STATE.cache_hold_since = time.time() - 60
st = call(path="/rotate/status", method="GET").json()
check("status names the held switch's target", st["cache_hold_to"] == "b" and st["may_pin"] is True)
R.PIN_DEVICES = ["phone"]
check("a device outside pin_devices → 403",
      call(path="/rotate/cache_hold", method="DELETE").status_code == 403
      and call(path="/rotate/status", method="GET").json()["may_pin"] is False
      and R.STATE.active_account == "a")
R.PIN_DEVICES = None
r = call(path="/rotate/cache_hold", method="DELETE")
check("skip switches at once", r.status_code == 200 and r.json() == {"active_account": "b", "previous_account": "a"}
      and R.STATE.active_account == "b" and R.STATE.cache_hold_since is None)
check("skip recorded as a switch naming the device",
      R.STATE.events[-1].type == "switch" and R.STATE.events[-1].reason == "cache hold skipped by laptop")
check("status shows no hold after it", call(path="/rotate/status", method="GET").json()["cache_hold_to"] is None)
fresh_state("a", {"a": R.Account(util_5h=0.2), "b": R.Account(util_5h=0.9)})
R.STATE.cache_hold_since = time.time()
check("an unusable target → 409", call(path="/rotate/cache_hold", method="DELETE").status_code == 409
      and R.STATE.active_account == "a")

print(f"\nall {PASS} checks passed")
