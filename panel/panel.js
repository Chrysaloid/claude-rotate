"use strict";
const KEY = new URLSearchParams(location.search).get("key");
function fmt(n) {return n >= 1e6 ? (n / 1e6).toFixed(2) + "M" : n >= 1e3 ? (n / 1e3).toFixed(1) + "k" : String(n)}
// Whole minutes in the past as "just now", "5 min ago", "3.5 h ago" or "2.1 d ago".
function ago(minutes) {
	return minutes < 1 ? "just now" : minutes < 60 ? minutes + " min ago" :
		minutes < 48 * 60 ? (minutes / 60).toFixed(1) + " h ago" : (minutes / 1440).toFixed(1) + " d ago";
}
// An ISO 8601 date and time from the server as "2026-12-12 18:24:15 (just now)":
// its own wall-clock time, without the offset, and how long ago it was.
function when(iso) {
	return `${iso.replace("T", " ").slice(0, 19)} (${ago(Math.round((Date.now() - Date.parse(iso)) / 60000))})`;
}
// A cell that sorts by `sort` rather than by its text: a raw number behind
// fmt() or a unit, "" for a value that goes last whichever the direction.
function td(html, sort) {
	return sort === undefined ? `<td>${html}</td>` : `<td data-sort="${sort}">${html}</td>`;
}
// Sortable tables: a click on a column header sorts the rows by that column,
// a second click on it reverses them. Each table keeps its column and direction
// across refresh(), which rebuilds every table through fill_table(). An empty
// or "—" cell sorts last in both directions; two numbers compare as numbers.
// sort_by: table id -> {title, descending}, title being the header text of the
// column to sort by. Its entries here are each table's sort until a header is
// clicked; a table with no entry, or a title no header has, keeps the server's order.
const sort_by = {
	"t-roster": { title: "last seen", descending: false },
	"t-warm": { title: "expires in", descending: false },
	"t-owner": { title: "$ equiv", descending: true },
	"t-device": { title: "$ equiv", descending: true },
	"t-model": { title: "$ equiv", descending: true },
	"t-account": { title: "$ equiv", descending: true },
};
function sort_key(row, column) {
	const cell = row.cells[column];
	const key = cell ? cell.dataset.sort ?? cell.textContent.trim() : "";
	return key === "—" ? "" : key;
}
function compare_keys(a, b) {
	const x = Number(a), y = Number(b);
	return !isNaN(x) && !isNaN(y) ? x - y : a.localeCompare(b, undefined, { numeric: true });
}
function sort_table(el) {
	const s = sort_by[el.id];
	if (!s || el.rows.length < 2) return;
	const column = Array.from(el.rows[0].cells).findIndex(th => th.textContent === s.title);
	if (column < 0) return;
	for (const th of el.rows[0].cells) {
		th.className = th.cellIndex === column ? s.descending ? "sorted-desc" : "sorted-asc" : "";
	}
	const rows = Array.from(el.rows).slice(1);
	rows.sort((a, b) => {
		const x = sort_key(a, column), y = sort_key(b, column);
		if (x === "" || y === "") return (x === "" ? 1 : 0) - (y === "" ? 1 : 0);
		return s.descending ? compare_keys(y, x) : compare_keys(x, y);
	});
	const body = rows[0].parentElement;
	for (const row of rows) body.appendChild(row);
}
function fill_table(el, html) {
	el.innerHTML = html;
	sort_table(el);
}
document.addEventListener("click", e => {
	const th = e.target.closest("th");
	const el = th?.closest("table");
	if (!el?.id) return;
	const s = sort_by[el.id], title = th.textContent;
	sort_by[el.id] = { title, descending: s?.title === title && !s.descending };
	sort_table(el);
});
// extra_columns: [{title, cell(row, key) -> html, sort(row, key)?}, ...] after
// the $ equiv column; sort gives the cell's sort key, as td() does.
function table(el, first_column, data, extra_columns = []) {
	let h = `<tr><th>${first_column}</th><th>req</th><th>in</th><th>out</th><th>cache r</th><th>cache w</th><th>$ equiv</th>` +
		extra_columns.map(c => `<th>${c.title}</th>`).join("") + "</tr>";
	for (const [k, v] of Object.entries(data)) h += `<tr><td>${k}</td><td>${v.requests}</td>${td(fmt(v.input_tokens), v.input_tokens)}` +
		`${td(fmt(v.output_tokens), v.output_tokens)}${td(fmt(v.cache_read), v.cache_read)}${td(fmt(v.cache_write), v.cache_write)}` +
		td("$" + v.cost_usd.toFixed(2), v.cost_usd) + extra_columns.map(c => td(c.cell(v, k), c.sort?.(v, k))).join("") + "</tr>";
	fill_table(el, h);
}
// A usage gauge; its white mark is the share of the window already elapsed,
// i.e. where usage at a constant rate from the window's start to its reset
// would stand now. No mark when the reset is unknown or already past. Any use
// above 0 gets the "used" class, whose minimum width keeps a 1% fill visible.
function gauge(used, reset, period_s, hot) {
	const left = reset - Date.now() / 1000;
	const pace = reset && left > 0 ? Math.min(100, Math.max(0, (1 - left / period_s) * 100)) : null;
	const classes = [hot ? "hot" : "", used > 0 ? "used" : ""].filter(Boolean).join(" ");
	return `<span class="gauge"><i class="${classes}" style="width:${Math.min(100, used * 100)}%"></i>` +
	(pace !== null ? `<em style="left:${pace}%" title="constant-rate pace: ${pace.toFixed(0)}% of the window elapsed"></em>` : "") + "</span>";
}
async function refresh() {
	const [st, stats] = await Promise.all([
		fetch("/rotate/status?key=" + KEY).then(r => r.json()),
		fetch("/rotate/stats?key=" + KEY).then(r => r.json())]);
	let rh = "<tr><th>device</th><th>owner</th><th>status</th><th>last seen</th><th>last model</th><th>via account</th><th>req 1h</th><th>tokens 1h</th></tr>";
	for (const [name, d] of Object.entries(stats.devices || {})) {
		const status = d.online ? '<span class="active">● online</span>' : '<span class="muted">○ idle</span>';
		// last_seen_min comes from the whole audit log: null only for a device with no request in it at all.
		const seen = d.last_seen_min === null ? "never" : ago(d.last_seen_min);
		rh += `<tr><td>${name}</td><td>${d.owner}</td>${td(status, d.online ? "online" : "idle")}${td(seen, d.last_seen_min ?? "")}` +
			`<td>${d.last_model || "—"}</td><td>${d.last_account || "—"}</td><td>${d.req_1h}</td>${td(fmt(d.tokens_1h), d.tokens_1h)}</tr>`;
	}
	fill_table(document.getElementById("t-roster"), rh);
	let h = "";
	for (const [name, a] of Object.entries(st.accounts)) {
		const u = a.effective_util_5h||0, w = a.effective_util_7d||0;
		// The account's own thresholds (account_options), else the global ones.
		const t5 = a.switch_threshold ?? st.switch_threshold, t7 = a.switch_threshold_7d ?? st.switch_threshold_7d;
		const act = name === st.active_account ? ' <span class="active">● active</span>' +
			(name === st.pinned_account ? ' <span class="muted">(pinned)</span>' : "") : "";
		const tags = (a.disabled ? ' <span class="alert-warn">(disabled)</span>' : "") +
			(a.priority !== 100 ? ` <span class="muted">prio ${a.priority}</span>` : "") +
			(t5 !== st.switch_threshold || t7 !== st.switch_threshold_7d ?
				` <span class="muted">thresholds ${(t5 * 100).toFixed(0)}% / ${(t7 * 100).toFixed(0)}%</span>` : "");
		// /rotate/status leaves the *_in_* keys out while the reset is unknown.
		h += `<p><b>${name}</b>${tags}${act}<br>5h ${gauge(u, a.reset_5h, 5 * 3600, u >= t5)}${(u * 100).toFixed(0)}%` +
			(a.reset_5h_in_min !== undefined ? ` <span class="muted">resets in ${a.reset_5h_in_min} min</span>` : "") +
			`<br>7d ${gauge(w, a.reset_7d, 7 * 86400, w >= t7)}${(w * 100).toFixed(0)}%` +
			(a.reset_7d_in_h !== undefined ? ` <span class="muted">resets in ${a.reset_7d_in_h} h</span>` : "") + `</p>`;
	}
	if (h) h += '<p class="muted"><span class="pace"></span>= the elapsed share of the window: a bar past it is using the limit faster than the window runs out</p>';
	document.getElementById("accounts").innerHTML = h;
	// /rotate/status' warm_caches: each session's prompt cache; "holds" = one that
	// makes a consume-first or priority-recovery switch off the active account wait.
	const warm = st.warm_caches || [];
	let wh = warm.length ? "<tr><th>device</th><th>session</th><th>model</th><th>account</th><th>cached</th><th>expires in</th><th>holds</th></tr>" : "";
	for (const c of warm) wh += `<tr><td>${c.device}</td><td class="muted">${c.session_id.slice(0, 8)}</td><td>${c.model || "—"}</td><td>${c.account}</td>` +
		`${td(fmt(c.cached_tokens), c.cached_tokens)}${td(Math.ceil(c.expires_in_s / 60) + " min", c.expires_in_s)}` +
		`${td(c.holds ? '<span class="active">holds</span>' : "", c.holds ? 1 : 0)}</tr>`;
	fill_table(document.getElementById("t-warm"), wh);
	// cache_hold_to: the account a held switch waits to move to; may_pin: this
	// device may skip the hold (pin_devices) - the "Ignore and switch now" button.
	const held = st.cache_hold_since ? (Date.now() / 1000 - st.cache_hold_since) / 60 : null;
	const to = st.cache_hold_to && st.cache_hold_to !== st.active_account ? st.cache_hold_to : null;
	document.getElementById("cache-hold").innerHTML = held !== null ?
		`a switch${to ? ` to <b>${to}</b>` : ""} waits for these caches: ${Math.floor(held)} of at most ${Math.round(st.warm_cache_hold_max_s / 60)} min` +
		(to && st.may_pin ? ` <button class="skip-cache-hold" data-to="${to}">Ignore and switch now</button>` : "") :
		warm.length ? "" : "none";
	document.getElementById("alerts").innerHTML = stats.alerts.length ?
		stats.alerts.map(a => `<div class="alert-${a.level}">⚠ ${a.text}</div>`).join("") : "none";
	// pro_plan_pln: the $ equiv as the zł share of a month of Pro plans (rotator.pro_plan_equivalent).
	// payment_owners: whose payments this device may mark done (payment_admins);
	// none = no "Payment done" column.
	const payable = stats.payment_owners || [];
	table(document.getElementById("t-owner"), "owner", stats.by_owner,
		[{ title: `${Math.round(stats.pro_plan_pln)} zł Pro equiv`, cell: v => `${v.pro_plan_pln.toFixed(2)} zł`, sort: v => v.pro_plan_pln }].concat(
			payable.length ? [{
				title: "payment",
				cell: (_, k) => (payable.includes(k) ? `<button class="payment-done" data-owner="${k}">Payment done</button>` : ""),
			}] : []));
	// Each owner's last payment (by_owner's since, from last_payment_date.json),
	// rebuilt on every refresh so the "ago" stays current; owners never paid are left out.
	document.getElementById("payment-dates").innerHTML = Object.entries(stats.by_owner)
		.filter(([, v]) => v.since).map(([k, v]) => `<div>${k}'s last payment: ${when(v.since)}</div>`).join("");
	table(document.getElementById("t-device"), "device", stats.by_device);
	table(document.getElementById("t-model"), "model", stats.by_model);
	table(document.getElementById("t-account"), "account", stats.by_account);
	document.getElementById("events").innerHTML = st.recent_events.length ?
		st.recent_events.map(e => `<div>${e.ts} — ${e.from} → ${e.to} (${e.reason})</div>`).join("") : "none";
	document.getElementById("upd").textContent = "updated " + new Date().toLocaleTimeString();
}
// "Payment done": the owner's consumption is counted from now on
// (POST /rotate/payment), and refresh() shows the new date in #payment-dates.
// A refused or failed request is shown in #payment-error until the next click.
// One listener on the table, which refresh() rebuilds.
document.getElementById("t-owner").addEventListener("click", async e => {
	const button = e.target.closest("button.payment-done");
	if (!button) return;
	const owner = button.dataset.owner;
	if (!confirm(`Mark ${owner}'s payment done now? Their consumption will be counted from now on.`)) return;
	button.disabled = true;
	const error = document.getElementById("payment-error");
	try {
		const r = await fetch(`/rotate/payment?owner=${encodeURIComponent(owner)}&key=${KEY}`, { method: "POST" });
		error.textContent = r.ok ? "" : `⚠ ${(await r.json()).error}`;
	} catch (err) {
		error.textContent = `⚠ ${err}`;
	}
	refresh();
});
// "Ignore and switch now": after a confirmation, the switch the warm caches
// hold happens at once (DELETE /rotate/cache_hold), and refresh() shows the
// new active account.
// A refused or failed request is shown in #cache-hold-error until the next click.
// One listener on #cache-hold, whose content refresh() rebuilds.
document.getElementById("cache-hold").addEventListener("click", async e => {
	const button = e.target.closest("button.skip-cache-hold");
	if (!button) return;
	const to = button.dataset.to;
	if (!confirm(`Switch every device to ${to} now? The sessions with warm caches on the active account will write their prompts again on ${to}.`)) return;
	button.disabled = true;
	const error = document.getElementById("cache-hold-error");
	try {
		const r = await fetch(`/rotate/cache_hold?key=${KEY}`, { method: "DELETE" });
		error.textContent = r.ok ? "" : `⚠ ${(await r.json()).error}`;
	} catch (err) {
		error.textContent = `⚠ ${err}`;
	}
	refresh();
});
// Poll only while the page is visible: a background tab fetches nothing, and
// coming back to it refreshes at once instead of showing stale numbers.
let timer = null;
function start_polling() {
	if (timer !== null) return;
	refresh();
	timer = setInterval(refresh, 10000);
}
function stop_polling() {
	clearInterval(timer);
	timer = null;
}
document.addEventListener("visibilitychange", () => {
	if (document.hidden) stop_polling();
	else start_polling();
});
if (!document.hidden) start_polling();
