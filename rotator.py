"""claude-rotate Phase 1: account-rotating auth proxy for Claude Code (Max subscriptions).

Devices point at this proxy and authenticate with an internal device key:

    export ANTHROPIC_BASE_URL=http://my-server:8484   # over tailscale
    export CLAUDE_CODE_OAUTH_TOKEN=<device key from confidential.json>

(or, to keep the device's own claude.ai login, ANTHROPIC_CUSTOM_HEADERS=
"X-Rotate-Device-Key: <device key>" instead of CLAUDE_CODE_OAUTH_TOKEN).

Per request, the proxy:
  1. maps the device key -> device name (401 if unknown; a wrong key also
     blocks the sending address for WRONG_KEY_BLOCK_S),
  2. swaps in the active account's real setup-token,
  3. forwards to api.anthropic.com (transparent, incl. SSE streaming),
  4. records usage + account utilization (from anthropic-ratelimit-unified-*
     headers) to logs/audit.jsonl and state.json,
  5. rotates accounts: consume-first by default (burn the account whose weekly
     window resets soonest — use-it-or-lose-it), with cooldown + hysteresis so
     accounts never ping-pong at the threshold; a switch that is not urgent
     waits while a session's prompt cache is still warm on the active account
     (warm_cache_hold_max_s at most),
  6. tells spent quota apart from per-minute burst 429s — a burst paces the
     same account (keeps the warm prompt cache) instead of rotating,
  7. optionally holds a request open until the soonest window reset when every
     account is spent (hold_max_s), so unattended runs finish on their own.

GET /rotate/status (device-key auth) returns live state for the admin page;
GET /rotate/panel serves that page, whose HTML, CSS, JS and icon live in panel/.
POST /rotate/pin?account=<name> switches every device to that account now and
pins it there; DELETE /rotate/pin releases the pin; DELETE /rotate/cache_hold -
the panel's "Ignore and switch now" - makes a switch that warm prompt caches
hold go ahead now (pin_devices may do all three).
POST /rotate/payment?owner=<name> - the panel's "Payment done" button - marks
an owner's payment done now in last_payment_date.json (payment_admins may).
"""

import asyncio
import json
import os
import sys
import time
from collections import deque
from dataclasses import asdict, dataclass, field, fields, replace
from pathlib import Path
from typing import ClassVar, TypeVar

import httpx
import json5
import uvicorn
from fastapi import FastAPI, Request
from fastapi.responses import (FileResponse, JSONResponse, Response,
                               StreamingResponse)

import codex_image
from confidential import CONFIDENTIAL_SECTIONS, read_confidential
from oai_compat import SseToOai, anthropic_to_oai, oai_to_anthropic

ROOT = Path(__file__).parent
# Two files, split by who writes them: confidential.json holds the secrets and is
# written by setup.py (account tokens, codex homes, device keys); config.json5 holds
# the settings and is edited by hand (JSON5, so it can carry comments).
CONFIDENTIAL_PATH = ROOT / "confidential.json"
SETTINGS_PATH = ROOT / "config.json5"
LEGACY_CONFIG_PATH = ROOT / "config.json"  # the single-file layout; ./setup.py migrate splits it
STATE_PATH = ROOT / "state.json"
# owner -> their last payment, written by the panel's "Payment done" button
# (POST /rotate/payment); the panel counts each owner's consumption from it.
LAST_PAYMENT_PATH = ROOT / "last_payment_date.json"
AUDIT_PATH = ROOT / "logs" / "audit.jsonl"

UPSTREAM = "https://api.anthropic.com"
# Alternative to sending the device key as the bearer token; see device_from_request.
DEVICE_KEY_HEADER = "x-rotate-device-key"
SESSION_HEADER = "x-claude-code-session-id"  # logged as the audit record's session_id
HOP = {
    "host", "connection", "keep-alive", "proxy-authenticate", "proxy-authorization",
    "te", "trailers", "transfer-encoding", "upgrade", "content-length", "accept-encoding",
    DEVICE_KEY_HEADER,  # the device key never goes upstream
}
# A wrong device key blocks the address that sent it for WRONG_KEY_BLOCK_S
# seconds: until then every request from it gets a bare 401, its key not even
# looked at, so guessing keys runs at one guess per block per address. The
# bare 401 does not say that a block is on.
WRONG_KEY_BLOCK_S = 10.0
BLOCKED_UNTIL: dict[str, float] = {}  # client address -> time.time() its block ends

app = FastAPI()
client = httpx.AsyncClient(base_url=UPSTREAM, timeout=httpx.Timeout(600.0, connect=15.0))
state_lock = asyncio.Lock()


T = TypeVar("T")


def from_json(cls: type[T], data: dict, where: str) -> T:
    """Dataclass `cls` from its JSON object. A key it has no field for is
    dropped with a warning: a misspelt config.json5 key, or a file from another
    version, must not stop the proxy from starting."""
    known = {f.name for f in fields(cls)}
    unknown = sorted(set(data) - known)
    if unknown:
        print(f"warning: ignoring unknown key(s) in {where}: {', '.join(unknown)}",
              file=sys.stderr)
    return cls(**{k: v for k, v in data.items() if k in known})


@dataclass(slots=True)
class Account_config:
    """A Claude account: its setup-token from confidential.json and its
    account_options from config.json5."""
    name: str
    token: str
    priority: int = 100  # lower = preferred tier
    disabled: bool = False  # benched: never picked, left at once when active
    switch_threshold: float | None = None  # None = the global switch_threshold
    switch_threshold_7d: float | None = None  # None = the global switch_threshold_7d


@dataclass(slots=True)
class Alerts_config:
    """config.json5's "alerts": when the panel warns."""
    device_tokens_per_hour: int = 5_000_000  # one device's tokens in the last hour
    expensive_model_patterns: list[str] = field(
        default_factory=lambda: ["opus", "fable", "mythos"])  # model id substrings
    util_warn: float = 0.8  # an account's 5h utilization


@dataclass(slots=True)
class Codex_config:
    """config.json5's "codex": image generation through the Codex CLI."""
    bin: str = "codex"
    model: str = "gpt-6.1-sol"
    reasoning_effort: str = "low"
    timeout_s: float = 300  # per image
    concurrency: int = 2  # images generated at once


@dataclass(slots=True)
class Token_usage:
    """The tokens one model used - TOKEN_USAGE_KEYS, the keys summarize_usage()
    writes into an audit record - and their API-equivalent cost. The counts are
    the API's own top-level "usage" keys, plus cache_creation_5m_input_tokens:
    the share of the cache writes that the API's nested "cache_creation"
    reports as ephemeral_5m_input_tokens."""
    model: str | None = None  # prices the tokens; no key of the API's "usage"
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read_input_tokens: int = 0
    cache_creation_input_tokens: int = 0  # every cache write, 5-minute and 1-hour
    # The 5-minute writes among them; the rest are priced as 1-hour writes, the
    # TTL Claude Code writes with - so is a record that predates this count.
    cache_creation_5m_input_tokens: int = 0

    @classmethod
    def from_api(cls, usage: dict, model: str | None) -> "Token_usage":
        """The counts of an API reply's or an audit record's "usage", used on
        `model`, as usage_counts() reads them."""
        return cls(model=model, **usage_counts(usage))

    @property
    def request_prompt_tokens(self) -> int | None:
        """The prompt of the one request these counts are - input, cache reads
        and cache writes - which picks a long-prompt price; None when the counts
        sum many requests."""
        return self.input_tokens + self.cache_read_input_tokens + self.cache_creation_input_tokens

    @property
    def cost_usd(self) -> float:
        """API-equivalent $ at the price_for() the model and the request's prompt
        get: input + output + cache reads at the cache-hit price + cache writes
        at CACHE_WRITE_5M_FACTOR or CACHE_WRITE_1H_FACTOR times the input price."""
        p_in, p_out, p_cache_read = price_for(self.model, self.request_prompt_tokens)
        writes_5m = min(self.cache_creation_5m_input_tokens, self.cache_creation_input_tokens)
        writes_1h = self.cache_creation_input_tokens - writes_5m
        return (
            self.input_tokens * p_in
            + self.output_tokens * p_out
            + self.cache_read_input_tokens * p_cache_read
            + writes_5m * p_in * CACHE_WRITE_5M_FACTOR
            + writes_1h * p_in * CACHE_WRITE_1H_FACTOR
        ) / 1_000_000


TOKEN_USAGE_KEYS = tuple(f.name for f in fields(Token_usage) if f.name != "model")


def usage_counts(usage: dict) -> dict[str, int]:
    """TOKEN_USAGE_KEYS' counts in an API reply's or an audit record's "usage";
    a missing or null count is 0, and any other key is dropped. The 5-minute
    cache writes come from the reply's "cache_creation" object when the usage
    does not have them as an audit record's flat key."""
    counts = {k: usage.get(k) or 0 for k in TOKEN_USAGE_KEYS}
    nested = usage.get("cache_creation")
    if not counts["cache_creation_5m_input_tokens"] and isinstance(nested, dict):
        counts["cache_creation_5m_input_tokens"] = nested.get("ephemeral_5m_input_tokens") or 0
    return counts


@dataclass(slots=True)
class Model_consumption(Token_usage):
    """One model's entry of a Consumption_record: its tokens and requests,
    priced without long-prompt prices - the size of each prompt is not known."""
    requests: int = 0

    @property
    def request_prompt_tokens(self) -> int | None:
        """None: these counts sum many requests."""
        return None


@dataclass(slots=True)
class Consumption_record:
    """An owner's usage up to `date` that the audit log does not hold - made
    before the proxy, say, or in a log since pruned. It stands in for the
    owner's audit records before `date`, which are then not counted."""
    usage: dict[str, Model_consumption]  # model id -> its tokens and requests, the id as their model
    date: str  # ISO 8601; a date alone, or a time without an offset, is local time


@dataclass(slots=True)
class Owner_config:
    """An entry of config.json5's "owners": the devices one person owns, for
    the panel's consumption by owner since their last payment (which is in
    last_payment_date.json, not here)."""
    # Device names, old ones too: an audit record keeps the name it was made under.
    devices: list[str] = field(default_factory=list)
    initial_consumption_record: Consumption_record | None = None


# API list prices per MTok [input, output] or [input, output, cache hit], by a
# substring of the model id: the first pattern the id contains wins, so a
# version's pattern comes before its family's. A cache hit left out costs
# DEFAULT_CACHE_READ_FACTOR times the input price. Cost columns are
# *API-equivalent* dollars: what this usage would cost pay-per-token.
# config.json5's "prices_per_mtok" replaces this table as a whole.
DEFAULT_PRICES = {
    "fable-5-2": [8.0, 40.0, 0.20], "mythos-5-2": [8.0, 40.0, 0.20],
    "fable-5-1": [10.0, 50.0, 0.25], "mythos-5-1": [10.0, 50.0, 0.25],
    "fable": [10.0, 50.0], "mythos": [10.0, 50.0],
    "opus-5-5": [4.0, 20.0, 0.20],
    "opus": [5.0, 25.0],
    "sonnet-5-5": [2.0, 10.0, 0.10],
    "sonnet-5": [2.0, 10.0],
    "sonnet": [3.0, 15.0],
    "haiku-5-5": [0.10, 0.50],  # a long prompt: DEFAULT_LONG_PROMPT_PRICES
    "haiku": [1.0, 5.0],
}
DEFAULT_CACHE_READ_FACTOR = 0.1  # the API's cache-hit price on most models, times input
CACHE_WRITE_5M_FACTOR = 1.25  # a 5-minute cache write, times input
CACHE_WRITE_1H_FACTOR = 2.0  # a 1-hour cache write, times input


@dataclass(slots=True)
class Long_prompt_price:
    """An entry of config.json5's "long_prompt_prices_per_mtok": the price of a
    request whose prompt - input, cache reads and cache writes - is over
    over_tokens, in place of its prices_per_mtok one."""
    over_tokens: int
    price: list[float]  # like a prices_per_mtok entry


# The prices of long prompts, matched like DEFAULT_PRICES but on their own: the
# first pattern the model id contains whose over_tokens the prompt exceeds.
# config.json5's "long_prompt_prices_per_mtok" replaces this table as a whole.
DEFAULT_LONG_PROMPT_PRICES = {
    "haiku-5-5": Long_prompt_price(over_tokens=100_000, price=[0.50, 2.50]),
}


def long_prompt_prices_from_json(data: dict | None) -> dict[str, Long_prompt_price]:
    """config.json5's "long_prompt_prices_per_mtok" as Long_prompt_price
    dataclasses; a malformed entry is dropped with a warning."""
    prices = {}
    for pattern, entry in (data or {}).items():
        where = f"config.json5 long_prompt_prices_per_mtok {pattern!r}"
        try:
            prices[pattern] = from_json(Long_prompt_price, entry, where)
        except (TypeError, AttributeError) as e:  # over_tokens or price missing, or no JSON object
            print(f"warning: ignoring {where} ({e})", file=sys.stderr)
    return prices


@dataclass(slots=True)
class Config:
    """The settings from config.json5, every one optional, with the accounts and
    devices from confidential.json. config.example.json5 documents the settings."""
    accounts: list[Account_config]  # only those with a token
    codex_accounts: list[codex_image.Codex_account_config]  # only those signed in
    devices: dict[str, str]  # device name -> device key
    bind: str = "127.0.0.1"
    port: int = 8484
    public_url: str = ""  # read by setup.py
    switch_threshold: float = 0.8
    switch_threshold_7d: float = 0.98
    strategy: str = "consume-first"  # or "least-used"
    switch_cooldown_s: float = 300
    switch_margin: float = 0.05
    consume_first_margin_s: float = 3600
    hold_max_s: float = 0  # 0 = return 429 when every account is spent
    pin_devices: list[str] | None = None  # devices that may pin an account; None = every device
    warm_cache_hold_max_s: float = 3600  # 0 = warm prompt caches never hold a switch
    warm_cache_min_tokens: int = 20_000  # a smaller cached prompt holds nothing
    prices_per_mtok: dict[str, list[float]] = field(default_factory=lambda: dict(DEFAULT_PRICES))
    long_prompt_prices_per_mtok: dict[str, Long_prompt_price] = field(
        default_factory=lambda: dict(DEFAULT_LONG_PROMPT_PRICES))
    alerts: Alerts_config = field(default_factory=Alerts_config)
    codex: Codex_config = field(default_factory=Codex_config)
    owners: dict[str, Owner_config] = field(default_factory=dict)  # owner name -> Owner_config
    payment_admins: list[str] | None = None  # owners whose devices may mark payments done; None = every device
    weekly_usd_limit: float = 300.0  # API-equivalent $ a Pro plan's weekly limit is worth
    pro_plan_pln: float = 89.99  # a Pro plan's monthly price in zł


def parse_iso_ts(value: str | None) -> float | None:
    """`value`, an ISO 8601 date or date and time, as epoch seconds; a date
    alone, or a time without an offset, is local time. None for None, and for
    a value that does not parse - owner_from_json warns about those."""
    import datetime as dt

    if value is None:
        return None
    try:
        return dt.datetime.fromisoformat(str(value)).timestamp()
    except ValueError:
        return None


def owner_from_json(name: str, data: dict | None) -> Owner_config:
    """An "owners" entry, its initial_consumption_record's usage as
    Model_consumption dataclasses. A malformed initial_consumption_record, or
    one whose date does not parse, is dropped with a warning rather than stop
    the proxy."""
    where = f"config.json5 owners {name!r}"
    owner = from_json(Owner_config, data or {}, where)
    record = owner.initial_consumption_record
    if record is not None:
        where_record = f"{where} initial_consumption_record"
        try:
            record = from_json(Consumption_record, record, where_record)
            record.usage = {model: from_json(Model_consumption, {**counts, "model": model},
                                             f"{where_record} usage {model!r}")
                            for model, counts in record.usage.items()}
        except (TypeError, AttributeError) as e:  # usage or date missing, or no JSON object
            print(f"warning: ignoring {where} initial_consumption_record ({e})", file=sys.stderr)
            record = None
        if record is not None and parse_iso_ts(record.date) is None:
            print(f"warning: ignoring {where} initial_consumption_record: its date "
                  f"{record.date!r} is no ISO 8601 date", file=sys.stderr)
            record = None
        owner.initial_consumption_record = record
    return owner


def load_config() -> Config:
    """config.json5 and confidential.json as one Config. account_options are
    merged into the accounts they name."""
    if not CONFIDENTIAL_PATH.exists():
        if LEGACY_CONFIG_PATH.exists():
            raise SystemExit("config.json is the old single-file layout — run: ./setup.py migrate")
        raise SystemExit("no confidential.json — run: ./setup.py, then add-account and add-device")
    confidential = read_confidential(CONFIDENTIAL_PATH)
    cfg = json5.loads(SETTINGS_PATH.read_text()) if SETTINGS_PATH.exists() else {}
    misplaced = [k for k in CONFIDENTIAL_SECTIONS if k in cfg]
    if misplaced:
        raise SystemExit(f"config.json5 has {', '.join(misplaced)} — those live in "
                         "confidential.json (written by ./setup.py); per-account settings go "
                         "under account_options")
    options = cfg.pop("account_options", None) or {}
    unknown = set(options) - set(confidential.accounts) - set(confidential.codex_accounts)
    if unknown:
        print(f"warning: account_options for unknown account(s): {', '.join(sorted(unknown))}",
              file=sys.stderr)
    loaded = []
    for name, token in confidential.accounts.items():
        if isinstance(token, str) and token.strip():
            loaded.append(from_json(Account_config,
                                    {**options.get(name, {}), "name": name, "token": token.strip()},
                                    f"config.json5 account_options {name!r}"))
        else:
            print(f"warning: skipping account '{name}' — no token in confidential.json "
                  f"(run: ./setup.py add-account {name})", file=sys.stderr)
    codex = []
    for name, codex_home in confidential.codex_accounts.items():
        home = Path(codex_home).expanduser()
        if not home.is_absolute():
            home = ROOT / home
        if (home / "auth.json").exists():
            codex.append(from_json(codex_image.Codex_account_config,
                                   {**options.get(name, {}), "name": name, "codex_home": str(home)},
                                   f"config.json5 account_options {name!r}"))
        else:
            print(f"warning: skipping codex account '{name}' — no auth.json in "
                  f"{home} (run: ./setup.py add-codex-account {name})",
                  file=sys.stderr)
    devices = confidential.devices
    if not loaded and not codex:
        raise SystemExit("no accounts with tokens configured — run: ./setup.py add-account <name>")
    # The old example config shipped a placeholder device key that is PUBLIC (it's
    # in the repo's history). It must never be accepted as a live credential:
    # refuse to start while one remains, so a migrated install that never ran
    # add-device can't open the proxy to anyone who read the example (GitHub issue #2).
    bad = [d for d, k in devices.items() if "REPLACE-WITH" in k]
    if bad:
        raise SystemExit(
            f"placeholder device key(s) in confidential.json: {', '.join(bad)} — the example "
            "value is public and must never be a valid credential. "
            "Run: ./setup.py add-device <name> (it replaces the placeholder).")
    if "alerts" in cfg:
        cfg["alerts"] = from_json(Alerts_config, cfg["alerts"] or {}, "config.json5 alerts")
    if "codex" in cfg:
        cfg["codex"] = from_json(Codex_config, cfg["codex"] or {}, "config.json5 codex")
    if "long_prompt_prices_per_mtok" in cfg:
        cfg["long_prompt_prices_per_mtok"] = long_prompt_prices_from_json(cfg["long_prompt_prices_per_mtok"])
    if "owners" in cfg:
        cfg["owners"] = {name: owner_from_json(name, data)
                         for name, data in (cfg["owners"] or {}).items()}
    return from_json(Config, {**cfg, "accounts": loaded, "codex_accounts": codex,
                              "devices": devices}, "config.json5")


CFG = load_config()
DEVICE_BY_KEY = {v: k for k, v in CFG.devices.items()}
ACCOUNTS = {a.name: a for a in CFG.accounts}
THRESHOLD = CFG.switch_threshold
THRESHOLD_7D = CFG.switch_threshold_7d
STRATEGY = CFG.strategy
COOLDOWN_S = CFG.switch_cooldown_s
SWITCH_MARGIN = CFG.switch_margin
CF_MARGIN_S = CFG.consume_first_margin_s
HOLD_MAX_S = CFG.hold_max_s
PIN_DEVICES = CFG.pin_devices
WARM_CACHE_HOLD_MAX_S = CFG.warm_cache_hold_max_s
WARM_CACHE_MIN_TOKENS = CFG.warm_cache_min_tokens
CODEX_ACCOUNTS = {a.name: a for a in CFG.codex_accounts}
CODEX_CFG = CFG.codex
# Each image is a `codex exec` process (~40s); cap how many run at once.
codex_slots = asyncio.Semaphore(CODEX_CFG.concurrency)


@dataclass(slots=True)
class Account:
    """What a Claude account's last replies said (the anthropic-ratelimit-unified-*
    headers). An account with no reply yet has the defaults: nothing used, no
    known reset."""
    util_5h: float = 0.0
    util_7d: float = 0.0
    reset_5h: float | None = None  # epoch seconds
    reset_7d: float | None = None
    status: str | None = None  # "allowed", "rejected", ...
    last_seen: float | None = None
    pace_until: float = 0.0  # a per-minute burst 429 holds requests back until then


@dataclass(slots=True)
class Event:
    """One switch, hold, pin or unpin, for /rotate/status. In JSON the two
    accounts are "from" and "to" (`from` is a Python keyword)."""
    ts: str
    type: str  # "switch", "hold", "pin" (of the account already active), "unpin" or "cache_hold"
    from_account: str
    to_account: str
    reason: str
    util: float | None = None  # a switch: the 5h utilization of the account it left

    JSON_KEYS: ClassVar[dict[str, str]] = {"from_account": "from", "to_account": "to"}

    @classmethod
    def from_json(cls, data: dict) -> "Event":
        field_names = {v: k for k, v in cls.JSON_KEYS.items()}
        return from_json(cls, {field_names.get(k, k): v for k, v in data.items()},
                         "a state.json event")

    def to_json(self) -> dict:
        return {self.JSON_KEYS.get(k, k): v for k, v in asdict(self).items()}


@dataclass(slots=True)
class Warm_cache:
    """The prompt cache one Claude Code session keeps on one account for one
    model, as its last reply left it. The proxy cannot ask the API whether a
    cache still exists; this is the cache the session's requests asked for, and
    the API keeps a cache *at most* its TTL after the last request that read or
    wrote it."""
    session_id: str
    model: str | None
    device: str
    account: str
    cached_tokens: int  # the last reply's cache reads + writes: the prompt prefix now cached
    ttl_s: float  # the longest cache_control TTL the last request asked for
    last_ts: float  # epoch seconds of that reply

    @property
    def expires_ts(self) -> float:
        return self.last_ts + self.ttl_s


@dataclass(slots=True)
class State:
    """What the proxy keeps across restarts; persisted as state.json."""
    active_account: str | None = None
    accounts: dict[str, Account] = field(default_factory=dict)
    events: list[Event] = field(default_factory=list)  # newest last, the last 200 kept
    last_switch_ts: float = 0
    codex: dict[str, codex_image.Codex_account] = field(default_factory=dict)
    pinned_account: str | None = None  # POST /rotate/pin's account, always the active one
    # warm_cache_key() -> the session's cache; expired ones are dropped on the next reply
    warm_caches: dict[str, Warm_cache] = field(default_factory=dict)
    cache_hold_since: float | None = None  # when warm caches first held the voluntary switch still wanted

    @classmethod
    def from_json(cls, data: dict) -> "State":
        state = from_json(cls, data, "state.json")
        state.accounts = {name: from_json(Account, info, f"state.json account {name!r}")
                          for name, info in state.accounts.items()}
        warm_caches = {}
        for key, cache in state.warm_caches.items():
            try:
                warm_caches[key] = from_json(Warm_cache, cache, f"state.json warm cache {key!r}")
            except TypeError as e:  # a required field missing
                print(f"warning: dropping a state.json warm cache ({e}): {cache}", file=sys.stderr)
        state.warm_caches = warm_caches
        events = []
        for event in state.events:
            try:
                events.append(Event.from_json(event))
            except TypeError as e:  # a required field missing
                print(f"warning: dropping a state.json event ({e}): {event}", file=sys.stderr)
        state.events = events
        state.codex = {name: from_json(codex_image.Codex_account, info,
                                       f"state.json codex account {name!r}")
                       for name, info in state.codex.items()}
        return state

    def to_json(self) -> dict:
        data = asdict(self)
        data["events"] = [e.to_json() for e in self.events]
        return data


def load_state() -> State:
    if not STATE_PATH.exists():
        return State(active_account=CFG.accounts[0].name if CFG.accounts else None,
                     accounts={a.name: Account() for a in CFG.accounts})
    state = State.from_json(json.loads(STATE_PATH.read_text()))
    if state.pinned_account is not None and (state.pinned_account not in ACCOUNTS
                                             or state.pinned_account != state.active_account):
        print(f"warning: dropping the pin on {state.pinned_account!r}: not the active account "
              "or no longer configured", file=sys.stderr)
        state.pinned_account = None
    return state


STATE = load_state()


def save_state() -> None:
    # Write-then-rename so a crash mid-write can never leave a truncated
    # state.json (which would refuse to parse on the next start).
    tmp = STATE_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(STATE.to_json(), indent=2))
    tmp.replace(STATE_PATH)


def audit(rec: dict) -> None:
    rec["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S%z")
    with AUDIT_PATH.open("a") as f:
        f.write(json.dumps(rec) + "\n")


def utilization(name: str) -> float:
    info = STATE.accounts.get(name, Account())
    now = time.time()
    # A window that has reset no longer counts against the account.
    if info.reset_5h and now >= info.reset_5h:
        return 0.0
    return info.util_5h


def util_7d(name: str) -> float:
    info = STATE.accounts.get(name, Account())
    if info.reset_7d and time.time() >= info.reset_7d:
        return 0.0
    return info.util_7d


def priority(name: str) -> int:
    """Lower = preferred. Accounts without a priority share the default tier."""
    return ACCOUNTS[name].priority


def disabled(name: str) -> bool:
    return ACCOUNTS[name].disabled


def threshold(name: str) -> float:
    """The 5h utilization at which this account is left: its own
    switch_threshold from account_options, else the global one."""
    own = ACCOUNTS[name].switch_threshold
    return THRESHOLD if own is None else own


def threshold_7d(name: str) -> float:
    """The weekly utilization that makes this account unusable: its own
    switch_threshold_7d from account_options, else the global one."""
    own = ACCOUNTS[name].switch_threshold_7d
    return THRESHOLD_7D if own is None else own


def usable(name: str) -> bool:
    return (not disabled(name)
            and utilization(name) < threshold(name) and util_7d(name) < threshold_7d(name))


WEEK_S = 7 * 24 * 3600


def weekly_reset(name: str) -> float:
    """The account's next weekly reset. A stored reset that has already passed
    is rolled forward by whole weeks: the new window's reset is only learned
    from the account's next reply, and until then the stale value would look
    like the soonest reset of all and draw a consume-first switch onto an
    account whose week has just started. /rotate/status reports this value as
    the account's reset_7d."""
    reset = STATE.accounts.get(name, Account()).reset_7d
    if not reset:
        return float("inf")
    now = time.time()
    if reset <= now:
        reset += ((now - reset) // WEEK_S + 1) * WEEK_S
    return reset


def relief_ts(name: str, now: float) -> float:
    """When this account is next usable: `now`, or the later of its blocking
    windows' resets. A week-exhausted account isn't helped by a 5h reset; an
    exhausted window with no known reset never clears (7d) or clears now (5h)."""
    info = STATE.accounts.get(name, Account())
    t = now
    if utilization(name) >= threshold(name):
        t = max(t, info.reset_5h or now)
    if util_7d(name) >= threshold_7d(name):
        t = max(t, info.reset_7d or float("inf"))
    return t


def earliest_relief() -> float:
    """Soonest moment any non-disabled account becomes usable again (relief_ts),
    for hold-until-reset and Retry-After; 5 minutes out if no account has a
    known reset ahead."""
    now = time.time()
    pool = [n for n in ACCOUNTS if not disabled(n)] or list(ACCOUNTS)
    reliefs = [t for t in (relief_ts(n, now) for n in pool) if now < t < float("inf")]
    return min(reliefs) if reliefs else now + 300


def pick_account() -> str:
    """Usable = not disabled, both windows under their thresholds (a passed
    reset counts as 0). Priority tiers come first: a lower `priority` account
    always beats a higher one, and the strategy orders accounts *within* a tier.

    consume-first (default): burn the usable account whose weekly window resets
    soonest — weekly quota is use-it-or-lose-it, so spend the perishable one.
    least-used: lowest 5h utilization.
    If nothing is usable, the non-disabled account that becomes usable soonest
    (relief_ts) -- never a week-exhausted account just because its 5h window
    reset long ago.
    """
    under = [n for n in ACCOUNTS if usable(n)]
    if under:
        if STRATEGY == "consume-first":
            return min(under, key=lambda n: (priority(n), weekly_reset(n), utilization(n)))
        return min(under, key=lambda n: (priority(n), utilization(n)))
    pool = [n for n in ACCOUNTS if not disabled(n)] or list(ACCOUNTS)
    now = time.time()
    return min(pool, key=lambda n: (relief_ts(n, now), priority(n)))


def record_event(type: str, from_account: str, to_account: str, reason: str,
                 util: float | None = None) -> None:
    """Append an event to STATE.events, keeping the last 200. Call under state_lock."""
    STATE.events.append(Event(ts=time.strftime("%Y-%m-%dT%H:%M:%S%z"), type=type,
                              from_account=from_account, to_account=to_account,
                              reason=reason, util=util))
    STATE.events = STATE.events[-200:]


def keep_pin(account: str, quota_hit: bool) -> bool:
    """Whether the active `account` stays where a pin put it. A pin holds while
    its account is usable; once the account is spent, benched or over a
    threshold - or the pin names another account - the pin ends here, with an
    "unpin" event, and the normal rules decide again. Call under state_lock."""
    pinned = STATE.pinned_account
    if pinned is None:
        return False
    if pinned == account and not quota_hit and usable(account):
        return True
    reason = ("not_active" if pinned != account else "quota_exhausted" if quota_hit
              else "account_disabled" if disabled(account) else "over_threshold")
    STATE.pinned_account = None
    record_event("unpin", pinned, pinned, reason)
    return False


# A cache_control breakpoint's "ttl" in seconds; a breakpoint without one is
# "5m", and a value not listed here counts as "5m" too.
CACHE_TTL_S = {"5m": 300.0, "1h": 3600.0}


def cache_ttl_s(payload: object) -> float | None:
    """The longest prompt-cache TTL a /v1/messages request body asks for, over
    all of its cache_control breakpoints (in system, tools, messages, or the
    top-level one of automatic caching); None when it sets no breakpoint."""
    longest = None
    stack = [payload]
    while stack:
        node = stack.pop()
        if isinstance(node, dict):
            control = node.get("cache_control")
            if isinstance(control, dict):
                ttl = CACHE_TTL_S.get(control.get("ttl", "5m"), CACHE_TTL_S["5m"])
                longest = ttl if longest is None else max(longest, ttl)
            stack.extend(v for v in node.values() if isinstance(v, (dict, list)))
        elif isinstance(node, list):
            stack.extend(v for v in node if isinstance(v, (dict, list)))
    return longest


def warm_cache_key(session_id: str, model: str | None) -> str:
    """STATE.warm_caches' key: a cache belongs to one model, and a session's
    side requests to a small model must not overwrite its main model's cache."""
    return f"{session_id} {model}"


def note_warm_cache(session_id: str | None, model: str | None, device: str, account: str,
                    usage: dict | None, ttl_s: float | None, now: float) -> None:
    """Record the prompt cache a successful /v1/messages reply read or wrote,
    and drop the caches that have expired. A reply without Claude Code's
    session id, a cache_control breakpoint or any cached tokens records
    nothing. Saved with the next save_state()."""
    for key in [k for k, c in STATE.warm_caches.items() if c.expires_ts <= now]:
        del STATE.warm_caches[key]
    if not session_id or ttl_s is None or not usage:
        return
    cached = (usage.get("cache_read_input_tokens") or 0) + (usage.get("cache_creation_input_tokens") or 0)
    if cached:
        STATE.warm_caches[warm_cache_key(session_id, model)] = Warm_cache(
            session_id=session_id, model=model, device=device, account=account,
            cached_tokens=cached, ttl_s=ttl_s, last_ts=now)


def holding_caches(account: str, now: float) -> list[Warm_cache]:
    """The warm caches on `account` big enough to hold a voluntary switch off
    it: at least warm_cache_min_tokens cached and not expired."""
    return [c for c in STATE.warm_caches.values()
            if c.account == account and c.expires_ts > now and c.cached_tokens >= WARM_CACHE_MIN_TOKENS]


def cache_hold(account: str, reason: str, now: float) -> bool:
    """Whether the voluntary switch `reason` (priority recovery or
    consume-first) off the active `account` waits, because a session's prompt
    cache is still warm there - a switch would make that session write its
    whole prompt again on the other account. It waits until no holding_caches()
    are left, but at most warm_cache_hold_max_s from the first request it held,
    so sessions that keep their caches warm all day cannot stop it for good.
    The first hold is recorded as a "cache_hold" event. Call under state_lock."""
    warm = holding_caches(account, now) if WARM_CACHE_HOLD_MAX_S > 0 else []
    if not warm:
        STATE.cache_hold_since = None
        return False
    if STATE.cache_hold_since is None:
        STATE.cache_hold_since = now
        record_event("cache_hold", account, account,
                     f"{reason} held: {len(warm)} warm prompt cache(s), "
                     f"{sum(c.cached_tokens for c in warm)} tokens")
    return now - STATE.cache_hold_since < WARM_CACHE_HOLD_MAX_S


async def note_response(account: str, headers: httpx.Headers, status: int) -> str | None:
    """Update account state from unified rate-limit headers; maybe switch.

    Returns what happened: "burst" (per-minute 429, paced — no rotation),
    "switched" (active account changed, retry can ride it), "exhausted"
    (quota gone and nowhere better to go), or None.
    """
    def _f(h):
        v = headers.get(h)
        return float(v) if v is not None else None

    async with state_lock:
        info = STATE.accounts.setdefault(account, Account())
        for key, header in (
            ("util_5h", "anthropic-ratelimit-unified-5h-utilization"),
            ("util_7d", "anthropic-ratelimit-unified-7d-utilization"),
            ("reset_5h", "anthropic-ratelimit-unified-5h-reset"),
            ("reset_7d", "anthropic-ratelimit-unified-7d-reset"),
        ):
            val = _f(header)
            if val is not None:
                setattr(info, key, val)
        if headers.get("anthropic-ratelimit-unified-status"):
            info.status = headers["anthropic-ratelimit-unified-status"]
        now = time.time()
        info.last_seen = now

        quota_hit = info.status == "rejected" or (
            status == 429 and (utilization(account) >= 1.0 or util_7d(account) >= 1.0))
        if status == 429 and not quota_hit:
            # Per-minute burst limit, not spent quota. Rotating would just move
            # the burst to the next account and drop its warm prompt cache —
            # pace this account briefly instead.
            try:
                pace = min(float(headers.get("retry-after", "")), 60.0)
            except ValueError:
                pace = 15.0
            info.pace_until = now + pace
            save_state()
            return "burst"

        verdict = None
        if STATE.active_account != account:
            # Another request already rotated; a retry rides the new active.
            verdict = "switched" if quota_hit else None
        else:
            cooled = now - STATE.last_switch_ts >= COOLDOWN_S
            over = (utilization(account) >= threshold(account)
                    or util_7d(account) >= threshold_7d(account))
            # A pinned account is left only once its pin ends (keep_pin).
            nxt = account if keep_pin(account, quota_hit) else pick_account()
            reason = None
            wanted = None  # a voluntary switch that warm prompt caches may hold (cache_hold)
            if nxt != account:
                if quota_hit:
                    reason = "quota_exhausted"  # hard stop: no cooldown, no margin
                elif disabled(account):
                    reason = "account_disabled"  # hard rule: leave immediately
                elif over and cooled:
                    # Hysteresis: only move to a meaningfully better account, so
                    # two accounts hovering at the line never ping-pong. A move
                    # to a preferred tier, or off a week-exhausted account,
                    # skips the margin.
                    if (util_7d(account) >= threshold_7d(account)
                            or priority(nxt) < priority(account)
                            or utilization(nxt) <= utilization(account) - SWITCH_MARGIN):
                        reason = f"utilization>={threshold(account)}"
                elif cooled and usable(nxt):
                    if priority(nxt) < priority(account):
                        # A preferred account has room again — pull traffic back.
                        wanted = "priority_recovery"
                    elif (STRATEGY == "consume-first"
                          and weekly_reset(nxt) < weekly_reset(account) - CF_MARGIN_S):
                        # Use-it-or-lose-it: proactively jump to an account whose
                        # weekly window expires clearly sooner than the active one's.
                        wanted = "consume_first"
                    # Neither is urgent: the active account is still usable, so a
                    # session's warm prompt cache on it may hold the switch a while.
                    if wanted and not cache_hold(account, wanted, now):
                        reason = wanted
            if wanted is None:
                STATE.cache_hold_since = None  # the next held switch starts its own hold
            if reason:
                STATE.active_account = nxt
                STATE.last_switch_ts = now
                STATE.cache_hold_since = None
                record_event("switch", account, nxt, reason, utilization(account))
                verdict = "switched"
            elif quota_hit:
                verdict = "exhausted"
        save_state()
        return verdict


def usage_from_sse(text: str, sink: dict) -> None:
    for line in text.splitlines():
        if line.startswith("data:") and '"usage"' in line:
            try:
                obj = json.loads(line[5:].strip())
            except json.JSONDecodeError:
                continue
            usage = obj.get("usage") or obj.get("message", {}).get("usage")
            if usage:
                for k, v in usage_counts(usage).items():
                    if v:
                        sink[k] = max(sink.get(k, 0), v)


def summarize_usage(usage: dict | None) -> dict | None:
    """A reply's "usage" as an audit record stores it: usage_counts(), a
    missing count 0. None when the reply had none."""
    if not usage:
        return None
    return usage_counts(usage)


# Audit-record key -> the unified rate-limit header it copies (as the header's
# string, the way util_5h always was). With both windows' utilization and
# resets in every record, the audit log alone is a per-request time series of
# each account's quota - e.g. to see between which two requests the weekly
# percent stepped, and what those requests cost.
AUDIT_RATE_LIMIT_HEADERS = {
    "util_5h": "anthropic-ratelimit-unified-5h-utilization",
    "util_7d": "anthropic-ratelimit-unified-7d-utilization",
    "reset_5h": "anthropic-ratelimit-unified-5h-reset",
    "reset_7d": "anthropic-ratelimit-unified-7d-reset",
    "ratelimit_status": "anthropic-ratelimit-unified-status",
}


def rate_limit_fields(headers: httpx.Headers) -> dict:
    """The audit record's rate-limit fields: util_5h always (None without the
    header, as before), the others only when the response carried them."""
    fields = {key: headers.get(header) for key, header in AUDIT_RATE_LIMIT_HEADERS.items()}
    return {key: value for key, value in fields.items() if value is not None or key == "util_5h"}


@app.get("/rotate/status")
async def rotate_status(request: Request):
    device = device_from_request(request)
    if device is None:
        return JSONResponse({"error": "unknown device key"}, status_code=401)
    now = time.time()
    accounts = {}
    for name in ACCOUNTS:
        info = asdict(STATE.accounts.get(name, Account()))
        info["effective_util_5h"] = utilization(name)
        info["effective_util_7d"] = util_7d(name)
        info["priority"] = priority(name)
        info["disabled"] = disabled(name)
        info["switch_threshold"] = threshold(name)
        info["switch_threshold_7d"] = threshold_7d(name)
        if info.get("reset_5h"):
            info["reset_5h_in_min"] = max(0, round((info["reset_5h"] - now) / 60))
        if info.get("reset_7d"):
            # The next weekly reset, rolled forward past a stored one that has
            # passed (weekly_reset): an account unused since its week turned
            # over would otherwise show a reset in the past.
            info["reset_7d"] = weekly_reset(name)
            info["reset_7d_in_h"] = max(0, round((info["reset_7d"] - now) / 3600, 1))
        accounts[name] = info
    holding = holding_caches(STATE.active_account, now) if WARM_CACHE_HOLD_MAX_S > 0 else []
    warm_caches = [dict(asdict(c), expires_in_s=round(c.expires_ts - now), holds=c in holding)
                   for c in sorted(STATE.warm_caches.values(), key=lambda c: c.expires_ts)
                   if c.expires_ts > now]
    return {
        "active_account": STATE.active_account,
        "pinned_account": STATE.pinned_account,
        "switch_threshold": THRESHOLD,
        "switch_threshold_7d": THRESHOLD_7D,
        "strategy": STRATEGY,
        "hold_max_s": HOLD_MAX_S,
        "warm_cache_hold_max_s": WARM_CACHE_HOLD_MAX_S,
        "warm_cache_min_tokens": WARM_CACHE_MIN_TOKENS,
        # Set while warm caches hold a voluntary switch (cache_hold); with
        # warm_cache_hold_max_s it says when the switch goes ahead regardless.
        # cache_hold_to: the account it would move to (DELETE /rotate/cache_hold).
        "cache_hold_since": STATE.cache_hold_since,
        "cache_hold_to": pick_account() if STATE.cache_hold_since is not None else None,
        # Whether this device may pin and skip a cache hold (pin_devices).
        "may_pin": PIN_DEVICES is None or device in PIN_DEVICES,
        "warm_caches": warm_caches,  # the soonest to expire first
        "accounts": accounts,
        "codex_accounts": {
            name: dict(asdict(STATE.codex.get(name, codex_image.Codex_account())),
                       usable=codex_image.usable(name, CODEX_ACCOUNTS, STATE.codex,
                                                 THRESHOLD, THRESHOLD_7D, now),
                       switch_threshold=codex_image.account_threshold(
                           CODEX_ACCOUNTS[name], THRESHOLD),
                       switch_threshold_7d=codex_image.account_threshold_7d(
                           CODEX_ACCOUNTS[name], THRESHOLD_7D))
            for name in CODEX_ACCOUNTS},
        "recent_events": [e.to_json() for e in STATE.events[-10:]],
    }


def pinning_device(request: Request) -> tuple[str | None, JSONResponse | None]:
    """The device asking to pin or release, or the reply that refuses it: 401
    for an unknown key, 403 for a device not in pin_devices."""
    device = device_from_request(request)
    if device is None:
        return None, JSONResponse({"error": "unknown device key"}, status_code=401)
    if PIN_DEVICES is not None and device not in PIN_DEVICES:
        return None, JSONResponse({"error": f"device {device!r} may not pin accounts "
                                           "(pin_devices in config.json5)"}, status_code=403)
    return device, None


def unusable_reason(name: str) -> str:
    """Why a not usable() account is not, for a refused pin."""
    if disabled(name):
        return "it is disabled in config.json5"
    if util_7d(name) >= threshold_7d(name):
        return f"its weekly window is at {util_7d(name):.0%}, over its {threshold_7d(name):.0%} threshold"
    return f"its 5h window is at {utilization(name):.0%}, over its {threshold(name):.0%} threshold"


@app.post("/rotate/pin")
async def rotate_pin(request: Request):
    """Switch every device to the `?account=` account now and pin it there: no
    voluntary switch (threshold, consume-first, priority recovery) leaves it
    until DELETE /rotate/pin, or until the account stops being usable, which
    ends the pin (keep_pin). 404 for an unknown account, 409 for one that is
    not usable now. The pin survives a restart (state.json)."""
    device, refusal = pinning_device(request)
    if refusal is not None:
        return refusal
    name = request.query_params.get("account", "")
    if name not in ACCOUNTS:
        return JSONResponse({"error": f"no account {name!r}", "accounts": list(ACCOUNTS)},
                            status_code=404)
    async with state_lock:
        if not usable(name):
            return JSONResponse({"error": f"{name} cannot be pinned: {unusable_reason(name)}"},
                                status_code=409)
        previous = STATE.active_account
        if previous != name:
            STATE.active_account = name
            STATE.last_switch_ts = time.time()  # after a release, the cooldown runs from here
            STATE.cache_hold_since = None
            record_event("switch", previous, name, f"pinned by {device}",
                         utilization(previous) if previous else None)
        elif STATE.pinned_account != name:
            record_event("pin", name, name, f"pinned by {device}")
        STATE.pinned_account = name
        save_state()
    return {"active_account": name, "pinned_account": name, "previous_account": previous}


@app.delete("/rotate/pin")
async def rotate_unpin(request: Request):
    """Release the pin: the normal rules pick the account again from the next
    reply on. Releasing with no pin on is not an error ("released": null)."""
    device, refusal = pinning_device(request)
    if refusal is not None:
        return refusal
    async with state_lock:
        released = STATE.pinned_account
        if released is not None:
            STATE.pinned_account = None
            record_event("unpin", released, released, f"released by {device}")
            save_state()
    return {"active_account": STATE.active_account, "released": released}


@app.delete("/rotate/cache_hold")
async def rotate_skip_cache_hold(request: Request):
    """Ignore the warm prompt caches that hold a voluntary switch (cache_hold)
    and make that switch now - the panel's "Ignore and switch now": every
    device moves to the account pick_account() chooses, as a "switch" event
    with the reason "cache hold skipped by <device>". The sessions whose caches
    held it write their prompts again there. 409 when no switch is held, or the
    account it would move to is no longer usable. pin_devices may do it."""
    device, refusal = pinning_device(request)
    if refusal is not None:
        return refusal
    async with state_lock:
        previous = STATE.active_account
        nxt = pick_account()
        if STATE.cache_hold_since is None or nxt == previous or not usable(nxt):
            return JSONResponse({"error": "no switch is waiting for warm prompt caches"}, status_code=409)
        STATE.active_account = nxt
        STATE.last_switch_ts = time.time()
        STATE.cache_hold_since = None
        record_event("switch", previous, nxt, f"cache hold skipped by {device}",
                     utilization(previous) if previous else None)
        save_state()
    return {"active_account": nxt, "previous_account": previous}


def presented_device_key(request: Request) -> tuple[str, str]:
    """The device key a request carries and where it carries it ("header",
    "bearer", "x-api-key" or "query"); ("", "") when it carries none."""
    # A device that keeps its own claude.ai login (so features that talk to
    # claude.ai directly - Claude in Chrome, claude.ai connectors, /usage - keep
    # working) sends its key in DEVICE_KEY_HEADER via ANTHROPIC_CUSTOM_HEADERS;
    # its Authorization then carries that login's token, which is never forwarded.
    key = request.headers.get(DEVICE_KEY_HEADER, "")
    if key:
        return key, "header"
    auth = request.headers.get("authorization", "")
    if auth.lower().startswith("bearer "):
        key, where = auth[7:], "bearer"
    else:
        key, where = request.headers.get("x-api-key", ""), "x-api-key"
    if not key:
        key, where = request.query_params.get("key", ""), "query"
    return (key, where) if key else ("", "")


def device_from_request(request: Request) -> str | None:
    """The device whose key the request carries, or None. A key that matches no
    device is logged and blocks the sending address (WRONG_KEY_BLOCK_S); a
    request with no key at all - a browser fetching /favicon.ico next to the
    panel - is refused without a block."""
    key, where = presented_device_key(request)
    if not key:
        return None
    device = DEVICE_BY_KEY.get(key)
    if device is None:
        block_wrong_key_sender(request, where, len(key))
    return device


def block_wrong_key_sender(request: Request, where: str, key_length: int) -> None:
    """Block the request's address and log it. The key itself is never logged:
    it may be a real secret sent to the wrong place, such as a client's own
    claude.ai token."""
    now = time.time()
    address = request.client.host if request.client else "?"
    if len(BLOCKED_UNTIL) > 1000:  # drop ended blocks, so many addresses cannot grow it forever
        for ended in [a for a, until in BLOCKED_UNTIL.items() if until <= now]:
            del BLOCKED_UNTIL[ended]
    BLOCKED_UNTIL[address] = now + WRONG_KEY_BLOCK_S
    print(f"warning: wrong device key from {address} ({key_length}-char key in {where}, "
          f"{request.method} {request.url.path}); address blocked for {WRONG_KEY_BLOCK_S:g}s",
          file=sys.stderr)


class BlockedAddressGuard:
    """ASGI middleware: a request from a blocked address gets a bare 401 before
    any route sees it. Plain ASGI rather than @app.middleware("http"), whose
    BaseHTTPMiddleware wraps every streamed SSE reply."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            client = scope.get("client")
            if BLOCKED_UNTIL.get(client[0] if client else "?", 0.0) > time.time():
                await Response(status_code=401)(scope, receive, send)
                return
        await self.app(scope, receive, send)


app.add_middleware(BlockedAddressGuard)


PRICES = CFG.prices_per_mtok  # see DEFAULT_PRICES
LONG_PROMPT_PRICES = CFG.long_prompt_prices_per_mtok  # see DEFAULT_LONG_PROMPT_PRICES
DEFAULT_PRICE = [5.0, 25.0]  # a model matching no pattern
ALERT_CFG = CFG.alerts


def price_for(model: str | None, prompt_tokens: int | None = None) -> tuple[float, float, float]:
    """$ per MTok (input, output, cache hit) of a request to `model` with a
    prompt of `prompt_tokens` (None = unknown): the first LONG_PROMPT_PRICES
    entry whose pattern the id contains and whose over_tokens the prompt
    exceeds, else the first PRICES pattern the id contains, else DEFAULT_PRICE.
    A price list without a cache hit gets DEFAULT_CACHE_READ_FACTOR times its
    input."""
    long = next((lp.price for pat, lp in LONG_PROMPT_PRICES.items()
                 if model and pat in model and prompt_tokens is not None and prompt_tokens > lp.over_tokens), None)
    price = long or next((p for pat, p in PRICES.items() if model and pat in model), DEFAULT_PRICE)
    p_in, p_out = price[0], price[1]
    return p_in, p_out, price[2] if len(price) > 2 else p_in * DEFAULT_CACHE_READ_FACTOR


@dataclass(slots=True)
class Usage_bucket:
    """The requests, tokens and API-equivalent $ of a group of audit records -
    one row of the panel's consumption tables; /rotate/stats sends its fields."""
    requests: int = 0
    input_tokens: int = 0
    output_tokens: int = 0
    cache_read: int = 0
    cache_write: int = 0
    cost_usd: float = 0.0

    def add(self, usage: Token_usage, requests: int = 1) -> None:
        """Add `requests` requests with `usage` and its cost."""
        self.requests += requests
        self.input_tokens += usage.input_tokens
        self.output_tokens += usage.output_tokens
        self.cache_read += usage.cache_read_input_tokens
        self.cache_write += usage.cache_creation_input_tokens
        self.cost_usd += usage.cost_usd


@dataclass(slots=True)
class Owner_bucket(Usage_bucket):
    """An owner's row: their Usage_bucket since their last payment."""
    pro_plan_pln: float = 0.0  # cost_usd as pro_plan_equivalent() prices it
    since: str | None = None  # their last_payment_date


def bump(buckets: dict[str, Usage_bucket], key: str, usage: Token_usage) -> None:
    """Add one request with `usage` and its cost to buckets[key], made when missing."""
    bucket = buckets.get(key)
    if bucket is None:
        bucket = buckets[key] = Usage_bucket()
    bucket.add(usage)


# Consumption by owner: config.json5's "owners" give each device an owner, and
# the panel sums each owner's audit records since their last payment (from
# last_payment_date.json), plus the initial_consumption_record when it is dated
# at or after that payment.
NO_OWNER = "(no owner)"  # a device no owner lists


@dataclass(slots=True)
class Last_payment:
    """An owner's entry in last_payment_date.json."""
    date: str  # ISO 8601, like Consumption_record.date


def read_last_payments() -> dict[str, Last_payment]:
    """last_payment_date.json as owner -> Last_payment; {} when there is no
    such file. Raises ValueError for a file that is no JSON object of entries
    with an ISO 8601 "date", and OSError for one that cannot be read."""
    if not LAST_PAYMENT_PATH.exists():
        return {}
    data = json.loads(LAST_PAYMENT_PATH.read_text())  # JSONDecodeError is a ValueError
    if not isinstance(data, dict):
        raise ValueError("no JSON object")
    payments = {}
    for owner, entry in data.items():
        where = f"{LAST_PAYMENT_PATH.name} {owner!r}"
        try:
            payment = from_json(Last_payment, entry, where)
        except (TypeError, AttributeError) as e:  # no "date", or no JSON object
            raise ValueError(f"{where}: {e}") from None
        if parse_iso_ts(payment.date) is None:
            raise ValueError(f"{where}: date {payment.date!r} is no ISO 8601 date")
        payments[owner] = payment
    return payments


def save_last_payments(payments: dict[str, Last_payment]) -> None:
    """Write last_payment_date.json, pretty-printed, by write-then-rename like
    save_state()."""
    tmp = LAST_PAYMENT_PATH.with_suffix(".json.tmp")
    tmp.write_text(json.dumps({owner: asdict(p) for owner, p in payments.items()}, indent=2) + "\n")
    tmp.replace(LAST_PAYMENT_PATH)


def load_last_payments() -> dict[str, Last_payment]:
    """read_last_payments() at startup: a file that cannot be read warns and
    counts as no payments rather than stop the proxy."""
    try:
        return read_last_payments()
    except (OSError, ValueError) as e:
        print(f"warning: ignoring {LAST_PAYMENT_PATH.name} ({e}); counting all of every owner's "
              "usage until it is fixed", file=sys.stderr)
        return {}


LAST_PAYMENTS = load_last_payments()


def last_payment_date(owner: str) -> str | None:
    """The date of `owner`'s last payment; None = count all of their usage."""
    payment = LAST_PAYMENTS.get(owner)
    return payment.date if payment is not None else None


def device_owners() -> dict[str, str]:
    """Device name -> its owner, for the devices some owner lists. A device
    listed by two owners stays with the first, with a warning."""
    owners: dict[str, str] = {}
    for name, owner in CFG.owners.items():
        for device in owner.devices:
            if device in owners and owners[device] != name:
                print(f"warning: config.json5 owners: {device!r} is owned by {owners[device]!r} "
                      f"already, not by {name!r} too", file=sys.stderr)
                continue
            owners[device] = name
    return owners


def owner_of(device: str, owners: dict[str, str]) -> str:
    """The owner of `device`, given device_owners()."""
    return owners.get(device, NO_OWNER)


def payment_owners(device: str) -> list[str]:
    """The owners whose payments `device` may mark done: every configured one
    for a device of a payment_admins owner, or for any device while
    payment_admins is left out; none for any other device."""
    admins = CFG.payment_admins
    if admins is not None and device_owners().get(device) not in admins:
        return []
    return list(CFG.owners)


@dataclass(slots=True, frozen=True)
class Owner_window:
    """Which of an owner's consumption counts. The defaults are an owner with
    no last payment and no initial_consumption_record: every record counts."""
    since: float = float("-inf")  # epoch seconds from which their audit records count
    initial_record_counts: bool = False  # whether their initial_consumption_record counts


def owner_windows() -> dict[str, Owner_window]:
    """Owner -> their Owner_window, for every configured owner. Records count
    from the last payment; a counted initial record covers everything before
    its date, so records count from that date then."""
    windows: dict[str, Owner_window] = {}
    for name, owner in CFG.owners.items():
        paid = parse_iso_ts(last_payment_date(name))
        since = paid if paid is not None else float("-inf")
        record = owner.initial_consumption_record
        record_ts = parse_iso_ts(record.date) if record is not None else None
        if record_ts is not None and record_ts >= since:
            windows[name] = Owner_window(since=record_ts, initial_record_counts=True)
        else:
            windows[name] = Owner_window(since=since)
    return windows


def pro_plan_equivalent(cost_usd: float) -> float:
    """API-equivalent $ as the share of a month of Pro plans they would use up,
    priced in zł: a month is 52/12 ≈ 4.333 weekly limits."""
    return cost_usd / (52 / 12 * CFG.weekly_usd_limit) * CFG.pro_plan_pln


# Incremental tail of audit.jsonl: every stat aggregate_audit() serves but the
# owners' is a rolling 24h window, so only that window is kept parsed in memory
# and each call reads just the bytes appended since the previous one — instead
# of re-parsing the whole (unbounded, append-only) file per panel view. The
# owners' sums since their payments, and each device's latest record, are
# kept up to date as the records go by.
@dataclass(slots=True)
class Audit_cache:
    """What _tail_audit() has read of audit.jsonl so far."""
    offset: int = 0  # bytes consumed: complete lines only
    sig: bytes = b""  # the file's first 64 bytes when last read, to tell a rewritten file
    records: deque["Audit_record"] = field(default_factory=deque)  # the last 24h's records, oldest first
    owners: dict[str, Usage_bucket] = field(default_factory=dict)  # owner -> their records since their payment
    last_seen: dict[str, "Audit_record"] = field(default_factory=dict)  # device -> its latest record in the whole log

    def reset(self) -> None:
        """Forget everything read: the file is gone or no longer the one read."""
        self.offset = 0
        self.sig = b""
        self.records.clear()
        self.owners.clear()
        self.last_seen.clear()


_AUDIT_CACHE = Audit_cache()


@dataclass(slots=True)
class Audit_record:
    """What the panel's stats read of an audit.jsonl line."""
    ts: float  # epoch seconds, from the line's "ts"
    device: str = "?"
    account: str | None = None
    # The line's "usage" and "model"; all counts 0 when the reply had none.
    usage: Token_usage = field(default_factory=Token_usage)

    @classmethod
    def from_line(cls, line: bytes) -> "Audit_record | None":
        """The record on an audit.jsonl line; None for a line that is no JSON
        object, has no parsable "ts" or has a "usage" that is no JSON object."""
        import datetime as dt

        try:
            data = json.loads(line)
            ts = dt.datetime.fromisoformat(data.get("ts", "")).timestamp()
            usage = Token_usage.from_api(data.get("usage") or {}, data.get("model"))
        except (json.JSONDecodeError, ValueError, AttributeError, TypeError):
            return None
        return cls(ts=ts, device=data.get("device", "?"), account=data.get("account"), usage=usage)


def _tail_audit() -> None:
    cache = _AUDIT_CACHE
    if not AUDIT_PATH.exists():
        cache.reset()
        return
    day_ago = time.time() - 86400
    with AUDIT_PATH.open("rb") as f:
        size = os.fstat(f.fileno()).st_size
        head = f.read(64)
        # A shrunken file, or changed leading bytes, means audit.jsonl was
        # rotated or rewritten out from under us — the cached window no
        # longer describes this file, so rebuild from the top. (Size alone
        # can't catch truncate-and-rewrite-bigger; the head fingerprint can.)
        if size < cache.offset or not head.startswith(cache.sig):
            cache.reset()
        cache.sig = head
        if size == cache.offset:
            return
        owners = device_owners()
        windows = owner_windows()
        f.seek(cache.offset)
        # Line by line, so that even the first read of a long file holds
        # one line in memory at a time, not the whole file.
        for line in f:
            # Consume complete lines only; a trailing partial line (an append
            # in flight from a writer outside this process) is left for the
            # next call.
            if not line.endswith(b"\n"):
                break
            cache.offset += len(line)
            rec = Audit_record.from_line(line)
            if rec is None:
                continue
            owner = owner_of(rec.device, owners)
            if rec.ts >= windows.get(owner, Owner_window()).since:
                bump(cache.owners, owner, rec.usage)
            latest = cache.last_seen.get(rec.device)
            if latest is None or rec.ts >= latest.ts:
                cache.last_seen[rec.device] = rec
            if rec.ts >= day_ago:
                cache.records.append(rec)


def aggregate_owners() -> dict[str, Owner_bucket]:
    """Owner -> their Owner_bucket since their last payment. Every configured
    owner is listed, used or not. Call after _tail_audit()."""
    names = list(CFG.owners)
    names += [n for n in _AUDIT_CACHE.owners if n not in names]
    windows = owner_windows()
    by_owner = {}
    for name in names:
        owner = CFG.owners.get(name) or Owner_config()
        logged = _AUDIT_CACHE.owners.get(name) or Usage_bucket()
        bucket = by_owner[name] = Owner_bucket(**asdict(logged), since=last_payment_date(name))
        if windows.get(name, Owner_window()).initial_record_counts:
            for consumption in owner.initial_consumption_record.usage.values():
                bucket.add(consumption, consumption.requests)
        bucket.pro_plan_pln = pro_plan_equivalent(bucket.cost_usd)
    return by_owner


def aggregate_audit() -> dict:
    """Roll up the last 24h of audit.jsonl by device/model/account, with alerts,
    each owner's consumption since their last payment, and the device roster,
    whose last seen / model / account come from the whole log."""
    now = time.time()
    hour_ago = now - 3600
    day_ago = now - 86400
    by_device: dict[str, Usage_bucket] = {}
    by_model: dict[str, Usage_bucket] = {}
    by_account: dict[str, Usage_bucket] = {}
    device_hour_tokens: dict = {}
    device_hour_reqs: dict = {}
    expensive_hour: dict = {}

    _tail_audit()
    records = _AUDIT_CACHE.records
    while records and records[0].ts < day_ago:
        records.popleft()
    for rec in records:
        dev = rec.device
        bump(by_device, dev, rec.usage)
        bump(by_model, rec.usage.model or "?", rec.usage)
        bump(by_account, rec.account or "?", rec.usage)
        if rec.ts >= hour_ago:
            total = rec.usage.input_tokens + rec.usage.output_tokens + rec.usage.cache_creation_input_tokens
            device_hour_tokens[dev] = device_hour_tokens.get(dev, 0) + total
            device_hour_reqs[dev] = device_hour_reqs.get(dev, 0) + 1
            model = rec.usage.model or ""
            if any(p in model for p in ALERT_CFG.expensive_model_patterns):
                key = f"{dev} / {model}"
                expensive_hour[key] = expensive_hour.get(key, 0) + 1

    alerts = []
    for dev, toks in device_hour_tokens.items():
        if toks > ALERT_CFG.device_tokens_per_hour:
            alerts.append({"level": "warn",
                           "text": f"{dev} consumed {toks:,} tokens in the last hour "
                                   f"(threshold {ALERT_CFG.device_tokens_per_hour:,})"})
    for key, n in expensive_hour.items():
        alerts.append({"level": "info", "text": f"expensive model in use: {key} — {n} requests in the last hour"})
    for name in ACCOUNTS:
        u = utilization(name)
        if u >= ALERT_CFG.util_warn:
            alerts.append({"level": "warn", "text": f"{name} 5h window at {u:.0%} (switch threshold {threshold(name):.0%})"})

    # Roster covers every registered device, traffic or not; a device with no
    # record anywhere in the log is the only one never seen.
    devices = {}
    owners = device_owners()
    for name in CFG.devices:
        latest = _AUDIT_CACHE.last_seen.get(name)
        devices[name] = {
            "owner": owner_of(name, owners),
            "online": bool(latest and now - latest.ts < 600),
            "last_seen_min": round((now - latest.ts) / 60) if latest else None,
            "last_model": latest.usage.model if latest else None,
            "last_account": latest.account if latest else None,
            "req_1h": device_hour_reqs.get(name, 0),
            "tokens_1h": device_hour_tokens.get(name, 0),
        }

    def rows(buckets: dict[str, Usage_bucket]) -> dict[str, dict]:
        return {key: asdict(bucket) for key, bucket in buckets.items()}

    return {"window": "last 24h", "devices": devices, "by_device": rows(by_device),
            "by_model": rows(by_model), "by_account": rows(by_account), "alerts": alerts,
            "by_owner": rows(aggregate_owners()), "pro_plan_pln": CFG.pro_plan_pln}


@app.get("/rotate/stats")
async def rotate_stats(request: Request):
    """aggregate_audit(), with the owners whose payments the asking device may
    mark done (payment_owners), for the panel's "Payment done" buttons."""
    device = device_from_request(request)
    if device is None:
        return JSONResponse({"error": "unknown device key"}, status_code=401)
    return {**aggregate_audit(), "payment_owners": payment_owners(device)}


@app.post("/rotate/payment")
async def rotate_payment(request: Request):
    """Mark the `?owner=` owner's payment done now: their date in
    last_payment_date.json becomes this moment, and the panel counts their
    consumption from it. 401 for an unknown key, 403 for a device outside
    payment_admins, 404 for an owner config.json5 does not list, and 500 for a
    last_payment_date.json that cannot be read - it is then left as it is."""
    import datetime as dt

    global LAST_PAYMENTS
    device = device_from_request(request)
    if device is None:
        return JSONResponse({"error": "unknown device key"}, status_code=401)
    name = request.query_params.get("owner", "")
    if not payment_owners(device):
        return JSONResponse({"error": f"device {device!r} may not mark payments "
                                       "(payment_admins in config.json5)"}, status_code=403)
    if name not in CFG.owners:
        return JSONResponse({"error": f"no owner {name!r}", "owners": list(CFG.owners)},
                            status_code=404)
    # Read again rather than trust LAST_PAYMENTS: a hand edit since the start is
    # kept, and a file that no longer parses is not overwritten.
    try:
        payments = read_last_payments()
    except (OSError, ValueError) as e:
        return JSONResponse({"error": f"cannot read {LAST_PAYMENT_PATH.name}: {e}"}, status_code=500)
    previous = payments.get(name)
    date = dt.datetime.now().astimezone().isoformat(timespec="seconds")
    payments[name] = replace(previous, date=date) if previous else Last_payment(date=date)
    save_last_payments(payments)
    LAST_PAYMENTS = payments
    _AUDIT_CACHE.reset()  # the owners' sums are kept since their payments: count them again
    print(f"payment of {name!r} marked done by {device} at {date}"
          f" (previous: {previous.date if previous else None})", file=sys.stderr)
    return {"owner": name, "date": date, "previous_date": previous.date if previous else None}


# The panel's page, style, script and icon live in panel/ and are read per
# request, so editing them needs no restart. Only the page asks for a device
# key: the stylesheet, script and icon hold no data — the script fetches it from
# /rotate/status and /rotate/stats with the page's ?key=. All of them are sent
# with no-cache: without a Cache-Control header a browser may reuse an old
# panel.js for hours after an edit or deploy, while the page itself comes fresh.
# no-cache still lets it revalidate with the ETag and get a 304 when nothing
# changed.
PANEL_DIR = ROOT / "panel"
PANEL_ASSETS = {"panel.css": "text/css", "panel.js": "text/javascript",
                "favicon.svg": "image/svg+xml"}
PANEL_HEADERS = {"cache-control": "no-cache"}


@app.get("/rotate/panel")
async def rotate_panel(request: Request):
    if device_from_request(request) is None:
        return JSONResponse({"error": "unknown device key — open /rotate/panel?key=<device key>"},
                            status_code=401)
    return FileResponse(PANEL_DIR / "panel.html", media_type="text/html", headers=PANEL_HEADERS)


@app.get("/rotate/panel/{asset}")
async def rotate_panel_asset(asset: str):
    if asset not in PANEL_ASSETS:
        return JSONResponse({"error": "not found"}, status_code=404)
    return FileResponse(PANEL_DIR / asset, media_type=PANEL_ASSETS[asset], headers=PANEL_HEADERS)


async def send_upstream(method: str, url: str, fwd_headers: dict, body: bytes):
    """The rotation loop shared by the transparent proxy and the OpenAI endpoint:
    pick the active account, pace bursts, retry through switches, optionally hold
    until the soonest window reset. Returns (upstream, account, retries, noted,
    verdict) — noted means note_response already ran for the returned response;
    verdict is note_response's word for the LAST 429 seen ("burst" / "switched" /
    "exhausted" / None)."""
    hold_deadline = time.time() + HOLD_MAX_S if HOLD_MAX_S else None
    retries = 0
    noted = False
    verdict = None
    while True:
        account = STATE.active_account
        fwd_headers["authorization"] = f"Bearer {ACCOUNTS[account].token}"
        pace = STATE.accounts.get(account, Account()).pace_until - time.time()
        if pace > 0:
            await asyncio.sleep(min(pace, 60))
        upstream = await client.send(
            client.build_request(method, url, headers=fwd_headers, content=body),
            stream=True)
        if upstream.status_code != 429:
            return upstream, account, retries, noted, verdict
        verdict = await note_response(account, upstream.headers, 429)
        wait = 0.0
        retry = verdict in ("switched", "burst") and retries < 5
        if not retry and verdict == "exhausted" and hold_deadline:
            # Every account is spent: hold the request open until the soonest
            # window reset instead of failing, so unattended runs finish.
            wait = min(earliest_relief() + 5, hold_deadline) - time.time()
            retry = wait > 0
        if not retry:
            noted = True
            return upstream, account, retries, noted, verdict
        await upstream.aread()
        await upstream.aclose()
        retries += 1
        if wait > 0:
            async with state_lock:
                record_event("hold", account, account, f"all accounts spent; holding {round(wait)}s")
                save_state()
            await asyncio.sleep(wait)


@app.post("/v1/chat/completions")
async def openai_chat(request: Request):
    """OpenAI-compatible front door (Phase 3): any OpenAI-format client or router
    rides the rotated Max capacity through here. Translation to /v1/messages with
    the oauth beta header; NO client headers are forwarded, so caller identity
    stops at this proxy — upstream sees one consumer per device key. When every
    account's window is spent this returns 503 + Retry-After (a breaker-friendly
    signal for routers), unlike the transparent proxy below, which stays
    transparent because Claude Code handles Anthropic's own 429s natively."""
    device = device_from_request(request)
    if device is None:
        return JSONResponse({"error": {"message": "claude-rotate: unknown device key",
                                       "type": "authentication_error"}}, status_code=401)
    if not ACCOUNTS:
        return JSONResponse({"error": {"message": "claude-rotate: no claude accounts configured",
                                       "type": "invalid_request_error"}}, status_code=503)
    try:
        oai = json.loads(await request.body())
    except json.JSONDecodeError:
        return JSONResponse({"error": {"message": "body is not valid JSON",
                                       "type": "invalid_request_error"}}, status_code=400)
    abody, err = oai_to_anthropic(oai)
    if err:
        return JSONResponse({"error": {"message": err, "type": "invalid_request_error"}},
                            status_code=400)
    fwd = {"content-type": "application/json", "accept-encoding": "identity",
           "anthropic-version": "2023-06-01", "anthropic-beta": "oauth-2025-04-20"}
    upstream, account, retries, noted, verdict = await send_upstream(
        "POST", "/v1/messages", fwd, json.dumps(abody).encode())

    rec = {"device": device, "account": account, "path": "/v1/chat/completions",
           "model": abody.get("model"), "status": upstream.status_code}
    if retries:
        rec["retries"] = retries
    resp_headers = {"x-rotate-account": account}
    for h in ("anthropic-ratelimit-unified-5h-utilization",
              "anthropic-ratelimit-unified-7d-utilization",
              "anthropic-ratelimit-unified-5h-reset",
              "anthropic-ratelimit-unified-status"):
        if upstream.headers.get(h):
            resp_headers[h] = upstream.headers[h]

    if upstream.status_code == 429 and verdict == "exhausted":
        await upstream.aread()
        await upstream.aclose()
        retry_after = max(1, round(earliest_relief() - time.time()))
        rec["status"] = 503
        audit(rec)
        return JSONResponse(
            {"error": {"message": "claude-rotate: every account's window is spent; "
                                  f"retry in {retry_after}s",
                       "type": "overloaded_error"}},
            status_code=503, headers=resp_headers | {"retry-after": str(retry_after)})

    if abody.get("stream") and upstream.status_code == 200 \
            and "text/event-stream" in upstream.headers.get("content-type", ""):
        tr = SseToOai()

        async def relay():
            try:
                async for chunk in upstream.aiter_bytes():
                    out = tr.feed(chunk.decode("utf-8", errors="replace"))
                    if out:
                        yield out.encode()
                yield tr.tail().encode()
            finally:
                await upstream.aclose()
                rec["usage"] = summarize_usage(tr.usage)
                rec.update(rate_limit_fields(upstream.headers))
                audit(rec)
                await note_response(account, upstream.headers, upstream.status_code)

        return StreamingResponse(relay(), status_code=200, headers=resp_headers,
                                 media_type="text/event-stream")

    content = await upstream.aread()
    await upstream.aclose()
    if not noted:
        await note_response(account, upstream.headers, upstream.status_code)
    rec.update(rate_limit_fields(upstream.headers))
    if upstream.status_code != 200:
        try:
            msg = json.loads(content).get("error", {}).get("message") \
                or content[:200].decode(errors="replace")
        except (json.JSONDecodeError, AttributeError):
            msg = content[:200].decode(errors="replace")
        audit(rec)
        return JSONResponse({"error": {"message": f"upstream: {msg}",
                                       "type": "api_error"}},
                            status_code=upstream.status_code, headers=resp_headers)
    data = json.loads(content)
    rec["usage"] = summarize_usage(data.get("usage"))
    audit(rec)
    return JSONResponse(anthropic_to_oai(data), headers=resp_headers)


@app.post("/v1/images/generations")
async def openai_images(request: Request):
    """OpenAI-compatible image endpoint (Phase 4) backed by ChatGPT-plan Codex
    accounts — see codex_image.py. One image per call, b64_json only (there is
    nowhere to host a URL). Every account spent -> 503 + Retry-After, same
    breaker-friendly contract as /v1/chat/completions."""
    device = device_from_request(request)
    if device is None:
        return JSONResponse({"error": {"message": "claude-rotate: unknown device key",
                                       "type": "authentication_error"}}, status_code=401)
    if not CODEX_ACCOUNTS:
        return JSONResponse({"error": {"message": "claude-rotate: no codex accounts "
                                                  "configured (./setup.py add-codex-account)",
                                       "type": "invalid_request_error"}}, status_code=503)
    try:
        body = json.loads(await request.body())
    except json.JSONDecodeError:
        return JSONResponse({"error": {"message": "body is not valid JSON",
                                       "type": "invalid_request_error"}}, status_code=400)
    prompt = (body.get("prompt") or "").strip()
    if not prompt:
        return JSONResponse({"error": {"message": "prompt is required",
                                       "type": "invalid_request_error"}}, status_code=400)
    if body.get("response_format", "b64_json") != "b64_json":
        return JSONResponse({"error": {"message": "only response_format=b64_json is supported",
                                       "type": "invalid_request_error"}}, status_code=400)

    async with codex_slots:
        result = await codex_image.generate(
            prompt, body.get("size"), accounts=CODEX_ACCOUNTS,
            state=STATE.codex, runner=codex_image.run_codex,
            codex_bin=CODEX_CFG.bin,
            model=CODEX_CFG.model,
            effort=CODEX_CFG.reasoning_effort,
            timeout_s=CODEX_CFG.timeout_s,
            threshold=THRESHOLD, threshold_7d=THRESHOLD_7D)
    async with state_lock:
        save_state()

    rec = {"device": device, "account": result["account"], "path": "/v1/images/generations",
           "model": CODEX_CFG.model, "kind": "image",
           "elapsed_s": result["elapsed_s"]}
    if len(result["tried"]) > 1:
        rec["retries"] = len(result["tried"]) - 1
    headers = {"x-rotate-account": result["account"] or "",
               "x-rotate-elapsed-s": str(result["elapsed_s"])}
    if result["ok"]:
        rec["status"] = 200
        audit(rec)
        return JSONResponse(codex_image.to_openai(result), headers=headers)
    if result["account"] is None:
        rec["status"] = 503
        audit(rec)
        return JSONResponse(
            {"error": {"message": "claude-rotate: no codex account has image quota left "
                                  f"({result['error']}); retry in {result['retry_after']}s",
                       "type": "overloaded_error"}},
            status_code=503, headers=headers | {"retry-after": str(result["retry_after"])})
    rec["status"] = 502
    audit(rec)
    return JSONResponse({"error": {"message": f"codex: {result['error']}",
                                   "type": "api_error"}}, status_code=502, headers=headers)


@app.api_route("/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "HEAD"])
async def proxy(request: Request, path: str):
    device = device_from_request(request)
    if device is None:
        return JSONResponse(
            {"type": "error", "error": {"type": "authentication_error",
                                        "message": "claude-rotate: unknown device key"}},
            status_code=401)
    if not ACCOUNTS:
        return JSONResponse(
            {"type": "error", "error": {"type": "invalid_request_error",
                                        "message": "claude-rotate: no claude accounts configured"}},
            status_code=503)

    body = await request.body()
    fwd_headers = {k: v for k, v in request.headers.items() if k.lower() not in HOP}
    fwd_headers["accept-encoding"] = "identity"
    fwd_headers.pop("x-api-key", None)

    model = None
    ttl_s = None  # the prompt-cache TTL the request asks for (cache_ttl_s)
    if body and request.method == "POST":
        try:
            payload = json.loads(body)
            model = payload.get("model")
            ttl_s = cache_ttl_s(payload)
        except (json.JSONDecodeError, UnicodeDecodeError, AttributeError):
            pass

    url = "/" + path + ("?" + str(request.url.query) if request.url.query else "")
    upstream, account, retries, noted, _verdict = await send_upstream(
        request.method, url, fwd_headers, body)

    rec = {"device": device, "account": account, "path": "/" + path,
           "model": model, "status": upstream.status_code}
    if retries:
        rec["retries"] = retries
    # Claude Code names its session in every request; with it an audit record
    # can be matched to the transcript entry it produced.
    session_id = request.headers.get(SESSION_HEADER)
    if session_id:
        rec["session_id"] = session_id
    resp_headers = {k: v for k, v in upstream.headers.items()
                    if k.lower() not in HOP and k.lower() != "content-encoding"}
    resp_headers["x-rotate-account"] = account

    def note_cache() -> None:
        """Record the session's prompt cache, before note_response() decides on
        a switch - which the cache may hold - and saves the state."""
        if upstream.status_code == 200 and rec["path"] == "/v1/messages":
            note_warm_cache(session_id, model, device, account, rec.get("usage"), ttl_s, time.time())

    if "text/event-stream" in upstream.headers.get("content-type", ""):
        usage_acc: dict = {}

        async def relay():
            try:
                async for chunk in upstream.aiter_bytes():
                    usage_from_sse(chunk.decode("utf-8", errors="replace"), usage_acc)
                    yield chunk
            finally:
                await upstream.aclose()
                rec["usage"] = summarize_usage(usage_acc)
                rec.update(rate_limit_fields(upstream.headers))
                audit(rec)
                note_cache()
                await note_response(account, upstream.headers, upstream.status_code)

        return StreamingResponse(relay(), status_code=upstream.status_code,
                                 headers=resp_headers,
                                 media_type=upstream.headers.get("content-type"))

    content = await upstream.aread()
    await upstream.aclose()
    try:
        rec["usage"] = summarize_usage(json.loads(content).get("usage"))
    except (json.JSONDecodeError, UnicodeDecodeError, AttributeError):
        pass
    rec.update(rate_limit_fields(upstream.headers))
    if rec["path"].startswith("/v1/messages") or rec.get("usage"):
        audit(rec)
    note_cache()
    if not noted:
        await note_response(account, upstream.headers, upstream.status_code)
    return Response(content=content, status_code=upstream.status_code, headers=resp_headers)


if __name__ == "__main__":
    uvicorn.run(app, host=CFG.bind, port=CFG.port,
                log_level="warning")
