// Chart audit: what the stacked chart in stonks-ui draws for every dimension.
//
// For each company, granularity, Income Statement line and axis, fetch the
// two series the UI fetches (/financials with breakdowns=true, with and
// without the axis), run the UI's own resolveDimensionStack on them, and
// classify each period of the undimensioned line:
//
//   exact             a split the API sends adds up
//   member_remainder  adds up, but a member is drawn with "(remainder)"
//   short             the split falls short; the gap is the gray metric bar
//   over              the members present exceed the line, nothing is drawn
//   unsplit           members exist that period but no sent split applies
//   gap_inside        no member that period, inside the members' span
//   no_breakdown      members exist but the API sends no split for the axis
//   no_members        nothing on the axis that period (outside its span)
//
// It then lists breaks: periods that look wrong beside their neighbours on
// the same line, axis and granularity, which is what a reader of the chart
// notices first. A period breaks when
//
//   status            it does not add up (gray over 0.5%, over, unsplit,
//                     gap_inside, a remainder) and the period before does,
//                     as does the period after unless this is the latest
//   members           the members it draws differ from the periods before
//                     and after, which agree with each other (a member
//                     missing for one quarter, a member not opened into its
//                     split for one quarter)
//   negative          it draws a member negative that is positive before
//                     (not on profit, income or tax lines, and not a
//                     corporate, reconciling, elimination or hedging member)
//
// Only named axes (Product, Geographical, Technology) and segment, product or
// region axes are read, as in 16_chart_breaks.sql.
// Breaks are printed per ticker and kept on each JSONL row under "breaks".
// Each row also keeps "views": every view the chart offers on the axis, with
// the periods it draws and the periods it draws exactly. With --tickers, the
// key lines' views are printed.
//
// Usage (the API must be running, Node 22.6+ for TypeScript type stripping):
//   node filings/scripts/chart_audit.mjs [--ui ../stonks-ui] [--tickers AAPL,MSFT]
//        [--api http://localhost:8000] [--out audit.jsonl] [--base before.jsonl]
//
// --base compares split coverage per line with an earlier --out file.
// --report reads an earlier --out file instead of the API and prints its
// summaries, so a saved run can be read again.
//
// Last it lists the axes that do not add up: every key line and charted axis
// whose periods with members do not all draw exactly, the work list of a
// company review.
//
// It also runs the KPI page's own groupTimelines (kpi-model.ts) on the
// responses that page fetches (/kpis/ quarterly, half_yearly and yearly,
// /kpis/guidance) and lists, per KPI, axis and timeline:
//
//   left out          a member with results that the card does not draw;
//                     where some color slot holds no drawn member with a
//                     result or guidance in one of its periods, on either
//                     timeline, it is a page bug, else the cut is wider
//                     than the palette (MAX_SERIES)
//   shared color      two drawn members on one color slot with a result or
//                     guidance in one period
//   moved color       a member on another color on the other timeline
//
// A page bug (the first with a color to spare, the other two) fails the
// run, and so does a KPI request that failed.
// KPI rows are kept in the JSONL with "kind": "kpi".

import { mkdtempSync, readFileSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join, resolve, dirname } from "node:path";
import { fileURLToPath } from "node:url";

const args = Object.fromEntries(
  process.argv.slice(2).reduce((pairs, arg, i, all) => {
    if (arg.startsWith("--")) pairs.push([arg.slice(2), all[i + 1] ?? ""]);
    return pairs;
  }, [])
);
const repo = resolve(dirname(fileURLToPath(import.meta.url)), "../..");
const uiDir = resolve(args.ui || join(repo, "../stonks-ui"));
const api = args.api || "http://localhost:8000";
const out = args.out || "chart_audit.jsonl";
const only = args.tickers ? args.tickers.split(",") : null;
const KEY = [
  "Revenue",
  "Net sales",
  "Cost of Revenue",
  "Gross Profit",
  "Operating Expenses",
  "Operating Income",
];

// The UI module imports its types from "@/lib/services/financial-data"; make
// that import type-only so Node can strip it, and load the copy.
const work = mkdtempSync(join(tmpdir(), "chart-audit-"));
const stackSource = readFileSync(
  join(uiDir, "src/components/charts/dimension-stack.ts"),
  "utf8"
).replace(
  /^import \{([^}]*)\} from "@\/lib\/services\/financial-data";/m,
  'import type {$1} from "./types.ts";'
);
// The copies are loaded alone from a temp dir: Node cannot resolve the
// UI's "@/" aliases, nor a relative import of a file not copied beside
// them. One left in means the UI module changed its imports, and loading it
// would fail with a less helpful error.
const COPIED = new Set(["./types.ts", "./fiscal-period.ts"]);
function checkImports(file, source) {
  for (const [line, target] of source.matchAll(/^import [^;]*from "([^"]*)";/gm)) {
    if (target.startsWith("@/") || (target.startsWith(".") && !COPIED.has(target))) {
      console.error(
        `chart-audit: ${uiDir}/src/${file} has an import this script does not rewrite: ` +
          `${line}\nUpdate the rewrite above it.`
      );
      process.exit(2);
    }
  }
}
checkImports("components/charts/dimension-stack.ts", stackSource);
writeFileSync(join(work, "types.ts"), "export {};\n");
writeFileSync(join(work, "dimension-stack.ts"), stackSource);
const { resolveDimensionStack } = await import(join(work, "dimension-stack.ts"));

// The KPI page's model: its one runtime import is the fiscal-period helpers,
// copied beside it; its service imports are types only.
const kpiSource = readFileSync(join(uiDir, "src/components/kpis/kpi-model.ts"), "utf8")
  .replace(/from "@\/lib\/fiscal-period";/, 'from "./fiscal-period.ts";')
  .replace(/^import type (\{[^}]*\}|\w+) from "@\/lib\/services\/[^"]*";/gm, 'import type $1 from "./types.ts";');
const fiscalSource = readFileSync(join(uiDir, "src/lib/fiscal-period.ts"), "utf8");
checkImports("components/kpis/kpi-model.ts", kpiSource);
checkImports("lib/fiscal-period.ts", fiscalSource);
writeFileSync(join(work, "fiscal-period.ts"), fiscalSource);
writeFileSync(join(work, "kpi-model.ts"), kpiSource);
const { groupTimelines, periodOf, MAX_SERIES } = await import(join(work, "kpi-model.ts"));

// A 404 for one axis of a line means it has no members there; for a
// company's labels (missingOk false) it means the ticker is unknown.
async function get(path, params, missingOk = true) {
  const url = new URL(api + path);
  for (const [k, v] of Object.entries(params)) url.searchParams.set(k, v);
  const response = await fetch(url);
  if (response.status === 404 && missingOk) return [];
  if (!response.ok) throw new Error(`${response.status} ${url}`);
  return response.json();
}

function parse(raw) {
  return raw.map(item => ({
    name: item.member || item.normalized_label || "Total",
    data: (item.values || [])
      .map(v => ({
        date: v.period_end,
        value: typeof v.value === "number" ? v.value : parseFloat(v.value) || 0,
        fiscal_quarter: v.fiscal_quarter,
      }))
      .sort((a, b) => a.date.localeCompare(b.date)),
    breakdowns: item.breakdowns?.length
      ? item.breakdowns.map(b => ({
          axis: b.axis,
          members: [...new Set(b.members)],
          fiscal_years: b.fiscal_years?.length ? [...b.fiscal_years] : undefined,
        }))
      : undefined,
  }));
}

const tolerance = v => Math.max(1, Math.abs(v) * 1e-6);

async function auditAxis(ticker, granularity, label, statement, axis) {
  const base = { ticker, granularity, normalized_labels: label, statement, breakdowns: "true" };
  const [memberRaw, totalRaw] = await Promise.all([
    get("/financials/", { ...base, axis }),
    get("/financials/", base),
  ]);
  const series = parse(memberRaw);
  const total = parse(Array.isArray(totalRaw) ? totalRaw.slice(0, 1) : [totalRaw])[0];
  const stack = resolveDimensionStack(
    { ticker, metric: label, granularity, series, total },
    axis
  );
  const splits = (total?.breakdowns ?? []).filter(b => b.axis === axis);
  const byMember = new Map(series.map(s => [s.name, new Map(s.data.map(p => [p.date, p.value]))]));
  const memberDates = [...new Set(series.flatMap(s => s.data.map(p => p.date)))].sort();
  const cuts = stack.cuts.length ? stack.cuts : [{ label: "", periods: stack.periods }];
  // The metric's own bar ("Revenue", "Revenue (remainder of ...)") is gray.
  const isGray = leaf => leaf.name === label || leaf.name.startsWith(`${label} (`);
  const drawnOn = (cut, date) => {
    const leaves = cut.periods[date] ?? [];
    const members = leaves.filter(l => !isGray(l));
    return {
      gray: leaves.find(isGray)?.value ?? 0,
      remainders: members.filter(l => l.name.endsWith("(remainder)")).map(l => l.name),
      leaves: members.map(l => [l.name, l.value]),
    };
  };
  const isExact = (view, value) =>
    view.leaves.length > 0 && view.gray <= tolerance(value) && view.remainders.length === 0;
  const views = stack.cuts.map(cut => ({ label: cut.label, exact: 0, drawn: 0, periods: 0 }));
  const periods = [];
  for (const { date, value } of total?.data ?? []) {
    const drawn = cuts.map(cut => drawnOn(cut, date));
    drawn.forEach((view, i) => {
      if (!views[i]) return;
      views[i].periods += 1;
      if (view.leaves.length) views[i].drawn += 1;
      if (isExact(view, value)) views[i].exact += 1;
    });
    // The view a reader sees first: something drawn, the least gray.
    const best = drawn.reduce(
      (a, b) => (b.leaves.length > 0 && (a.leaves.length === 0 || b.gray < a.gray) ? b : a),
      drawn[0]
    );
    const present = series.filter(s => byMember.get(s.name).has(date)).length;
    let status;
    if (splits.length === 0) status = present ? "no_breakdown" : "no_members";
    else if (best.leaves.length === 0) {
      if (!present) {
        const inside = date > memberDates[0] && date < memberDates.at(-1);
        status = inside ? "gap_inside" : "no_members";
      } else {
        const over = splits.some(split => {
          const sum = split.members.reduce((acc, m) => acc + (byMember.get(m)?.get(date) ?? 0), 0);
          return split.members.some(m => byMember.get(m)?.has(date)) && sum - value > tolerance(value);
        });
        status = over ? "over" : "unsplit";
      }
    } else if (best.gray > tolerance(value)) status = "short";
    else if (best.remainders.length) status = "member_remainder";
    else status = "exact";
    periods.push({
      date,
      status,
      grayPct: value ? +((100 * best.gray) / Math.abs(value)).toFixed(2) : null,
      remainders: best.remainders,
      leaves: best.leaves,
    });
  }
  return { ticker, granularity, label, statement, axis, members: series.map(s => s.name), splits: splits.map(s => s.members), periods, views, breaks: CHARTED_AXIS(axis) ? breaks(periods, label) : [] };
}

const ADDS_UP = new Set(["exact", "no_breakdown", "no_members"]);
const addsUp = p => ADDS_UP.has(p.status) || (p.status === "short" && p.grayPct < 0.5);
const names = p => p.leaves.map(([n]) => n).sort().join("|");
// Breaks are read on the axes 16_chart_breaks.sql reads: axes an override
// named (Product, Geographical, Technology) and segment, product or region
// axes. A member that changes
// sign by nature, or a profit line whose segments can lose money, is not a
// negative break.
// An axis an override named (Product, Geographical, Technology) has no namespace.
const CHARTED_AXIS = axis => !axis.includes(":") || /segment|product|geograph|region/i.test(axis);
const SIGNED = /corporate|unallocated|reconcil|eliminat|hedg|intersegment/i;
const SIGNED_LINE = /income|profit|loss|margin|earnings|tax/i;

function breaks(periods, label) {
  const found = [];
  periods.forEach((p, i) => {
    const before = periods[i - 1], after = periods[i + 1];
    if (!before) return;
    const drawnBefore = new Map(before.leaves);
    if (!addsUp(p) && addsUp(before) && (!after || addsUp(after)))
      found.push({ date: p.date, kind: "status", detail: `${p.status}${p.grayPct ? ` gray ${p.grayPct}%` : ""}${p.remainders.length ? ` ${p.remainders.join(", ")}` : ""}` });
    if (after && before.leaves.length && names(before) === names(after) && names(p) !== names(before)) {
      const here = new Set(p.leaves.map(([n]) => n));
      const missing = [...drawnBefore.keys()].filter(n => !here.has(n));
      const added = [...here].filter(n => !drawnBefore.has(n));
      found.push({ date: p.date, kind: "members", detail: `missing ${missing.join(", ") || "-"}; added ${added.join(", ") || "-"}` });
    }
    const negative = p.leaves
      .filter(([n, v]) => v < 0 && (drawnBefore.get(n) ?? 0) > 0 && !SIGNED.test(n) && !SIGNED_LINE.test(label))
      .map(([n]) => n);
    if (negative.length) found.push({ date: p.date, kind: "negative", detail: negative.join(", ") });
  });
  return found;
}

// KPI page: what each card's cut draws, from the page's own groupTimelines
// on the responses the page fetches. One row per KPI, axis and timeline,
// with the members that report results there and those the cut leaves out,
// two drawn members on one color slot in one period, and a member whose
// slot differs between the timelines. A member's periods are counted as the
// page's memberSlots counts them: its results and guidance on both
// timelines, each placed by the page's periodOf, so a half sits on the
// quarter it closes. A left-out member is a page bug when some slot holds
// no drawn member sharing one of its periods: the page had a color for it.
async function auditKpis(id, ticker) {
  // A 404 is no KPIs; any other failure is an error row, never a clean page.
  const fetchKpis = granularity => get("/kpis/", { ticker, granularity });
  const [quarterly, halfYearly, yearly, guidance] = await Promise.all([
    fetchKpis("quarterly"),
    fetchKpis("half_yearly"),
    fetchKpis("yearly"),
    get("/kpis/guidance", { ticker }),
  ]);
  // The page draws halves on the quarterly timeline (loadQuarterly).
  const key = s => `${s.kpi}|${s.axis}|${s.member}`;
  const halves = new Map(halfYearly.map(s => [key(s), s]));
  const merged = quarterly.map(s => {
    const h = halves.get(key(s));
    if (!h) return s;
    halves.delete(key(s));
    return { ...s, values: [...s.values, ...h.values] };
  });
  const all = { quarterly: [...merged, ...halves.values()], yearly };
  const groups = groupTimelines(all, { guidance });

  // kpi|axis -> member -> periods ("timeline:order") with a result or guidance.
  const figures = new Map();
  const add = (kpi, axis, member, period) => {
    if (!member) return;
    const cut = figures.get(`${kpi}|${axis}`) ?? new Map();
    figures.set(`${kpi}|${axis}`, cut);
    const periods = cut.get(member) ?? new Set();
    cut.set(member, periods);
    periods.add(period);
  };
  for (const g of ["quarterly", "yearly"])
    for (const s of all[g]) for (const v of s.values) add(s.kpi, s.axis, s.member, `${g}:${periodOf(v, g).order}`);
  for (const issue of guidance) {
    const g = issue.fiscal_quarter === null ? "yearly" : "quarterly";
    const at = periodOf({ fiscal_year: issue.fiscal_year, fiscal_quarter: issue.fiscal_quarter, period_end: null }, g);
    add(issue.kpi, issue.axis, issue.member, `${g}:${at.order}`);
  }

  // Each cut's views and drawn members' slots, on both timelines.
  const views = [];
  const slotsOf = new Map(); // kpi|axis -> member -> {quarterly, yearly}
  for (const granularity of ["quarterly", "yearly"])
    for (const group of groups[granularity])
      for (const view of group.views) {
        if (view.id === "total") continue;
        views.push({ granularity, kpi: group.kpi, view });
        const cut = slotsOf.get(`${group.kpi}|${view.id}`) ?? new Map();
        slotsOf.set(`${group.kpi}|${view.id}`, cut);
        for (const s of view.series) cut.set(s.name, { ...(cut.get(s.name) ?? {}), [granularity]: s.slot });
      }

  const out = [];
  for (const { granularity, kpi, view } of views) {
    const cut = figures.get(`${kpi}|${view.id}`) ?? new Map();
    const slots = slotsOf.get(`${kpi}|${view.id}`);
    const reported = new Set(
      all[granularity].filter(s => s.kpi === kpi && s.axis === view.id && s.member && s.values.length).map(s => s.member)
    );
    const drawn = new Set(view.series.map(s => s.name));
    const at = new Map();
    for (const periods of cut.values()) for (const p of periods) at.set(p, (at.get(p) ?? 0) + 1);
    const leftOut = [...reported]
      .filter(member => !drawn.has(member))
      .map(member => {
        const periods = cut.get(member) ?? new Set();
        const own = [...periods].filter(p => p.startsWith(`${granularity}:`));
        const years = all[granularity]
          .filter(s => s.kpi === kpi && s.axis === view.id && s.member === member)
          .flatMap(s => s.values.map(v => v.fiscal_year));
        // A slot is free when none of its drawn members shares a period.
        const free = Array.from({ length: MAX_SERIES }, (_, slot) => slot).some(
          slot =>
            ![...slots].some(
              ([other, on]) =>
                Object.values(on).includes(slot) && [...(cut.get(other) ?? [])].some(p => periods.has(p))
            )
        );
        return { member, periods: own.length, from: Math.min(...years), to: Math.max(...years), free_slot: free };
      });
    // Two drawn members on one slot with a result or guidance in one period.
    const shown = s => new Set([...s.layers.result.keys(), ...s.layers.guidance.keys()]);
    const clashes = [];
    for (let i = 0; i < view.series.length; i++)
      for (let j = i + 1; j < view.series.length; j++) {
        const [a, b] = [view.series[i], view.series[j]];
        if (a.slot !== b.slot) continue;
        const bs = shown(b);
        const shared = [...shown(a)].filter(o => bs.has(o));
        if (shared.length) clashes.push({ members: [a.name, b.name], slot: a.slot, periods: shared.length });
      }
    const moves = [...slots]
      .filter(([, on]) => on.quarterly !== undefined && on.yearly !== undefined && on.quarterly !== on.yearly)
      .map(([member, on]) => ({ kpi, axis: view.id, member, ...on }));
    out.push({
      kind: "kpi",
      company_id: id,
      ticker,
      granularity,
      kpi,
      axis: view.id,
      members: reported.size,
      drawn: drawn.size,
      at_once: Math.max(0, ...at.values()),
      left_out: leftOut,
      page_bug: leftOut.some(m => m.free_slot),
      clashes,
      slot_moves: moves,
    });
  }
  return out;
}

const tickers = [];
const seen = new Set();
const pinned = new Set();
for (const line of readFileSync(join(repo, "migrations/data/company-ids.csv"), "utf8").trim().split("\n").slice(1)) {
  const [id, ticker] = line.split(",");
  pinned.add(ticker);
  if (seen.has(id) || (only && !only.includes(ticker))) continue;
  seen.add(id);
  tickers.push([Number(id), ticker]);
}
// Every ticker of the file counts, a company's second one (GOOG) included.
const unknown = only ? only.filter(t => !pinned.has(t)) : [];
if (unknown.length) {
  console.error(`chart-audit: ${unknown.join(", ")} not in migrations/data/company-ids.csv`);
  process.exit(2);
}

const rows = args.report
  ? readFileSync(args.report, "utf8").trim().split("\n").map(l => JSON.parse(l)).filter(r => !only || only.includes(r.ticker))
  : [];
const notIngested = new Set();
const jobs = args.report ? [] : tickers.flatMap(([id, ticker]) =>
  ["yearly", "quarterly"].map(granularity => async () => {
    let labels;
    try {
      labels = await get("/financials/normalized-labels", { ticker, granularity, statement: "Income Statement" }, false);
    } catch (error) {
      // A full run reads every pinned company, and a company pinned ahead of
      // its ingest is unknown to the API; one asked for by name is an error.
      if (!only && String(error).startsWith("404 ")) {
        notIngested.add(ticker);
        return;
      }
      rows.push({ company_id: id, ticker, granularity, error: String(error) });
      return;
    }
    const combos = new Map();
    for (const l of labels) if (l.axis) combos.set(`${l.normalized_label}|${l.axis}`, [l.normalized_label, l.axis]);
    for (const [label, axis] of combos.values()) {
      try {
        rows.push({ company_id: id, ...(await auditAxis(ticker, granularity, label, "Income Statement", axis)) });
      } catch (error) {
        rows.push({ company_id: id, ticker, granularity, label, axis, error: String(error) });
      }
    }
  })
);
if (!args.report)
  for (const [id, ticker] of tickers)
    jobs.push(async () => {
      try {
        rows.push(...(await auditKpis(id, ticker)));
      } catch (error) {
        rows.push({ kind: "kpi", company_id: id, ticker, error: String(error) });
      }
    });
let next = 0;
await Promise.all(Array.from({ length: 6 }, async () => { while (next < jobs.length) await jobs[next++](); }));
if (!args.report) writeFileSync(out, rows.map(r => JSON.stringify(r)).join("\n") + "\n");

// Coverage: periods of each key line where some axis draws a split that adds up.
function coverage(list) {
  const ok = new Map(), all = new Map();
  for (const r of list) {
    if (!KEY.includes(r.label) || !r.periods) continue;
    const key = `${r.company_id}|${r.ticker}|${r.label}|${r.granularity}`;
    for (const p of r.periods) {
      if (!all.has(key)) { all.set(key, new Set()); ok.set(key, new Set()); }
      all.get(key).add(p.date);
      if (p.status === "exact" || p.status === "member_remainder") ok.get(key).add(p.date);
    }
  }
  return { ok, all };
}
const now = coverage(rows);
const before = args.base
  ? coverage(readFileSync(args.base, "utf8").trim().split("\n").map(l => JSON.parse(l)))
  : null;
console.log(args.report ? `read ${rows.length} rows from ${args.report}` : `wrote ${rows.length} rows to ${out}; ${rows.filter(r => r.error).length} errors`);
if (notIngested.size) console.log(`not ingested, skipped: ${[...notIngested].sort().join(", ")}`);
console.log("periods with a split that adds up / periods of the line");
console.log("co ticker metric               yearly        quarterly");
const lines = [...new Set([...now.all.keys()].map(k => k.split("|").slice(0, 3).join("|")))].sort(
  (a, b) => Number(a.split("|")[0]) - Number(b.split("|")[0]) || a.localeCompare(b)
);
for (const line of lines) {
  const cells = ["yearly", "quarterly"].map(g => {
    const key = `${line}|${g}`;
    const n = now.all.get(key)?.size ?? 0, y = now.ok.get(key)?.size ?? 0;
    const was = before ? `${before.ok.get(key)?.size ?? 0}->` : "";
    return `${was}${y}/${n}`.padEnd(13);
  });
  const [id, ticker, label] = line.split("|");
  console.log(`${id.padStart(2)} ${ticker.padEnd(6)} ${label.padEnd(20)} ${cells.join(" ")}`);
}

const broken = rows.filter(r => r.breaks?.length);
console.log(`\nbreaks: ${broken.reduce((n, r) => n + r.breaks.length, 0)} periods on ${broken.length} line/axis/granularity series`);
for (const r of broken.sort((a, b) => a.company_id - b.company_id || a.label.localeCompare(b.label) || a.axis.localeCompare(b.axis))) {
  for (const b of r.breaks)
    console.log(`${String(r.company_id).padStart(2)} ${r.ticker.padEnd(6)} ${r.granularity.padEnd(9)} ${r.label} | ${r.axis} | ${b.date} ${b.kind}: ${b.detail}`);
}

if (only) {
  console.log("\nviews: periods drawn exactly / drawn / periods of the line");
  for (const r of rows.filter(r => KEY.includes(r.label) && r.views?.length > 1)) {
    for (const v of r.views)
      console.log(`${String(r.company_id).padStart(2)} ${r.ticker.padEnd(6)} ${r.granularity.padEnd(9)} ${r.label} | ${r.axis} | ${v.exact}/${v.drawn}/${v.periods} ${v.label.slice(0, 90)}`);
  }
}

// Axes that do not add up: every key line and charted axis with members in a
// period that does not draw exactly. A reader picking that axis sees these
// periods gray or unsplit; each is a finding until fixed or explained. A
// gray under 0.5% (a member reprinted coarser) is left out.
const fine = p => p.status === "exact" || (p.status === "short" && p.grayPct < 0.5);
function runs(periods, all) {
  // A run is consecutive periods of the line with one status.
  const index = new Map(all.map((p, i) => [p.date, i]));
  const out = [];
  for (const p of periods) {
    const last = out.at(-1);
    if (last && last.status === p.status && index.get(p.date) === last.at + 1) {
      last.to = p.date;
      last.at += 1;
    } else out.push({ status: p.status, from: p.date, to: p.date, at: index.get(p.date) });
  }
  return out.map(r => `${r.from.slice(0, 7)}${r.to !== r.from ? ".." + r.to.slice(0, 7) : ""} ${r.status}`);
}
const gaps = rows
  .filter(r => KEY.includes(r.label) && r.periods && CHARTED_AXIS(r.axis))
  .map(r => {
    const withMembers = r.periods.filter(p => p.status !== "no_members");
    return { r, withMembers, bad: withMembers.filter(p => !fine(p)) };
  })
  .filter(g => g.withMembers.length && g.bad.length)
  .sort((a, b) => a.r.company_id - b.r.company_id || a.r.label.localeCompare(b.r.label) || a.r.axis.localeCompare(b.r.axis) || a.r.granularity.localeCompare(b.r.granularity));
console.log(`\naxes that do not add up: ${gaps.length} line/axis/granularity series (exact / periods with members)`);
for (const { r, withMembers, bad } of gaps) {
  const shown = runs(bad, r.periods);
  console.log(
    `${String(r.company_id).padStart(2)} ${r.ticker.padEnd(6)} ${r.granularity.padEnd(9)} ${r.label} | ${r.axis} | ` +
      `${withMembers.length - bad.length}/${withMembers.length} | ${shown.slice(0, 4).join("; ")}${shown.length > 4 ? ` (+${shown.length - 4})` : ""}`
  );
}

// KPI page: cuts that leave a member with results out, members of one cut
// on one color in the same period, and members whose color changes between
// the timelines. Each is a page bug or a cut wider than the palette.
const kpiCuts = rows.filter(r => r.kind === "kpi" && !r.error);
const leaving = kpiCuts.filter(r => r.left_out.length);
const order = (a, b) => a.company_id - b.company_id || a.kpi.localeCompare(b.kpi) || a.axis.localeCompare(b.axis) || a.granularity.localeCompare(b.granularity);
console.log(`\nKPI cuts that leave members out: ${leaving.length} of ${kpiCuts.length} kpi/axis/granularity cuts (drawn / members, most at once on either timeline)`);
for (const r of leaving.sort(order)) {
  const names = r.left_out.map(m => `${m.member} ${m.from}${m.to !== m.from ? "-" + m.to : ""} (${m.periods})`);
  console.log(
    `${String(r.company_id).padStart(2)} ${r.ticker.padEnd(6)} ${r.granularity.padEnd(9)} ${r.kpi} | ${r.axis} | ` +
      `${r.drawn}/${r.members}, ${r.at_once} at once${r.page_bug ? " (page bug: a color to spare)" : ""} | ${names.slice(0, 4).join("; ")}${names.length > 4 ? ` (+${names.length - 4})` : ""}`
  );
}
const clashing = kpiCuts.filter(r => r.clashes.length).sort(order);
console.log(`\nKPI cuts with two members on one color in a period: ${clashing.length}`);
for (const r of clashing)
  for (const c of r.clashes)
    console.log(`${String(r.company_id).padStart(2)} ${r.ticker.padEnd(6)} ${r.granularity.padEnd(9)} ${r.kpi} | ${r.axis} | slot ${c.slot}: ${c.members.join(" and ")} (${c.periods} periods)`);
const moves = kpiCuts.filter(r => r.granularity === "quarterly").flatMap(r => r.slot_moves.map(m => ({ ...m, ticker: r.ticker, company_id: r.company_id })));
console.log(`\nKPI members whose color differs between the timelines: ${moves.length}`);
for (const m of moves)
  console.log(`${String(m.company_id).padStart(2)} ${m.ticker.padEnd(6)} ${m.kpi} | ${m.axis} | ${m.member}: quarterly ${m.quarterly}, yearly ${m.yearly}`);
// The page's own bugs fail the run; a cut wider than the palette is a
// finding about the data, listed above and not a failure.
const pageBugs = leaving.filter(r => r.page_bug).length + clashing.length + moves.length;
if (pageBugs) {
  console.error(`\nchart-audit: ${pageBugs} KPI page bugs (left out with colors to spare, shared colors, colors that move)`);
  process.exitCode = 1;
}

// Errors fail the run: a company whose labels or one of whose axes could
// not be read would otherwise read as clean.
const errors = rows.filter(r => r.error);
if (errors.length) {
  console.error(`\n${errors.length} errors:`);
  for (const r of errors.slice(0, 20))
    console.error(`${r.ticker} ${r.kind === "kpi" ? "KPIs" : r.granularity} ${r.label ?? ""} ${r.axis ?? ""}: ${r.error}`);
  process.exitCode = 1;
}
