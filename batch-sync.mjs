// Single-runner multi-worker batch archiver (Jenis 2: 1 run per 2 hours).
// Fetches complete Solana blocks via RPC Fast Aperture getBlock across 4 worker threads,
// decodes all 14 DEXes (log events + full tx inner CPI), writes to MotherDuck in 1 batch,
// ensures live SQL candle views exist, and supports BENCH_MINUTES side-by-side verification.
import { Worker } from 'worker_threads';
import { DuckDBInstance } from '@duckdb/node-api';
import fs from 'fs';
import path from 'path';
import zlib from 'zlib';
import { Registry, Candles, WSOL, encodeTicksV2, encodeCandlesV2, MintDict } from './decode.mjs';

const KEY = process.env.APERTURE_KEY;
const MD = process.env.MOTHERDUCK_TOKEN || '';
const OUT = process.env.OUT || '';
const RPC = `https://solana-rpc.rpcfast.com/?api_key=${KEY}`;
const WORKERS = Math.max(1, Number(process.env.WORKERS || 4));
const CONC_PER_WORKER = Math.max(1, Number(process.env.CONC_PER_WORKER || 12));
const BENCH_MINUTES = Number(process.env.BENCH_MINUTES || 0);
const BENCH_LAG_MIN = Number(process.env.BENCH_LAG_MIN || 15);
const MAX_GAP_HOURS = Number(process.env.MAX_GAP_HOURS || 19);
const MAX_SLOTS_PER_RUN = Math.max(5000, Number(process.env.MAX_SLOTS_PER_RUN || 32000)); // ~2h at ~260 slots/min (~22m at 24 RPS, never hits job timeout)

if (!KEY) {
  console.error('Missing APERTURE_KEY');
  process.exit(1);
}

const tStart = Date.now();
const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

async function rpc(method, params) {
  for (let i = 0; ; i++) {
    try {
      const res = await fetch(RPC, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        signal: AbortSignal.timeout(30000),
        body: JSON.stringify({ jsonrpc: '2.0', id: 1, method, params }),
      });
      const j = await res.json();
      if (j.error) {
        if (/skipped|not available|cleaned/i.test(j.error.message) || j.error.code === -32007 || j.error.code === -32009) return null;
        throw new Error(j.error.message);
      }
      return j.result;
    } catch (e) {
      if (i >= 5) throw e;
      await new Promise((r) => setTimeout(r, 1000 * (i + 1)));
    }
  }
}

async function timeAt(slot) {
  for (let k = 0; k < 50; k++) {
    const t = await rpc('getBlockTime', [slot + k]);
    if (t != null) return t;
  }
  return null;
}

async function slotAt(first, tip, targetSec) {
  let lo = first;
  let hi = tip;
  while (hi - lo > 2) {
    const mid = Math.floor((lo + hi) / 2);
    const t = await timeAt(mid);
    if (t == null || t >= targetSec) hi = mid;
    else lo = mid;
  }
  return lo;
}

// Resilient MotherDuck connection: if trial expired / paused / unreachable, seamlessly
// fall back to DIRECT-ARCHIVE mode writing Brotli ticks + candles1m straight to OUT (data/hourly).
let mdInst = null;
let db = null;
if (MD) {
  try {
    mdInst = await DuckDBInstance.create(`md:?motherduck_token=${MD}`);
    db = await mdInst.connect();
    await db.run(`CREATE DATABASE IF NOT EXISTS solana_ticks`);
    await db.run(`CREATE TABLE IF NOT EXISTS solana_ticks.main.ticks (mint VARCHAR, ts BIGINT, p FLOAT)`);
  } catch (e) {
    db = null;
    try { mdInst?.closeSync?.(); } catch {}
    mdInst = null;
    log('MotherDuck unavailable (using zero-gap direct Brotli archive mode):', String(e.message || e).slice(0, 220));
    if (!OUT && BENCH_MINUTES === 0) throw e;
  }
}

// Seed SOL/USD from MotherDuck or live Raydium v4 SOL/USDC vaults via RPC Fast
let seedSolUsd = 0;
if (db) {
  try {
    const sr = (await db.runAndReadAll(`SELECT p::DOUBLE p FROM solana_ticks.main.ticks WHERE mint='${WSOL}' ORDER BY ts DESC LIMIT 1`)).getRowObjects()[0];
    if (sr && Number(sr.p) > 1) seedSolUsd = Number(sr.p);
  } catch {}
}
if (!(seedSolUsd > 1)) {
  try {
    const mr = await rpc('getMultipleAccounts', [
      ['DQyrAcCrDXQ7NeoqGgDCZwBvWDcYmFCjSb9JtteuvPpz', 'HLmqeL62xR1QoZ1HKKbXRrdN1p3phKpxRMb2VVopvBBz'],
      { encoding: 'base64', commitment: 'confirmed', dataSlice: { offset: 64, length: 8 } },
    ]);
    const b0 = mr?.value?.[0]?.data?.[0] ? Buffer.from(mr.value[0].data[0], 'base64') : null;
    const b1 = mr?.value?.[1]?.data?.[0] ? Buffer.from(mr.value[1].data[0], 'base64') : null;
    if (b0 && b0.length >= 8 && b1 && b1.length >= 8) {
      const solAmt = Number(b0.readBigUInt64LE(0)) / 1e9;
      const usdcAmt = Number(b1.readBigUInt64LE(0)) / 1e6;
      if (solAmt > 0 && usdcAmt > 0) seedSolUsd = usdcAmt / solAmt;
    }
  } catch {}
}

const first = (await rpc('getFirstAvailableBlock', [])) + 300;
const tip = await rpc('getSlot', [{ commitment: 'finalized' }]);
const firstTime = await timeAt(first);
const tipTime = await timeAt(tip);
log(`RPC retention: slot ${first} (${new Date(firstTime * 1000).toISOString()}) -> tip ${tip} (${new Date(tipTime * 1000).toISOString()}) | seed SOL/USD=${seedSolUsd.toFixed(2)} | md=${db ? 'online' : 'direct-fallback'}`);

let targetRanges = []; // [[startSlot, endSlot], ...]
const targetMsWindows = [];
let windowStartMs = 0;
let windowEndMs = 0;

if (BENCH_MINUTES > 0) {
  // Exact completed window ending BENCH_LAG_MIN minutes ago so we can compare directly vs Jenis 1 (archive.yml)
  const endSec = Math.floor((Date.now() - BENCH_LAG_MIN * 60000) / 60000) * 60;
  const startSec = Math.max(firstTime + 60, endSec - BENCH_MINUTES * 60);
  windowStartMs = startSec * 1000;
  windowEndMs = endSec * 1000;
  const s0 = await slotAt(first, tip, startSec);
  const s1 = await slotAt(first, tip, endSec);
  targetRanges.push([s0, s1]);
  log(`BENCH_MODE (${BENCH_MINUTES} min): ${new Date(windowStartMs).toISOString()} -> ${new Date(windowEndMs).toISOString()} | slots ${s0}..${s1} (${s1 - s0 + 1} slots)`);
} else if (db) {
  // Production mode (MotherDuck online): find all missing or thin (<30% median) minutes in the last MAX_GAP_HOURS
  const lookbackSec = Math.max(firstTime + 60, Math.floor(Date.now() / 1000) - MAX_GAP_HOURS * 3600);
  const rows = (await db.runAndReadAll(`SELECT (ts // 60000)::BIGINT m, count(*)::BIGINT n FROM solana_ticks.main.ticks WHERE ts >= ${lookbackSec * 1000} GROUP BY 1`)).getRowObjects();
  const map = new Map(rows.map((r) => [Number(r.m), Number(r.n)]));
  const ns = [...map.values()].sort((a, b) => a - b);
  const med = ns.length ? ns[Math.floor(ns.length / 2)] : 5000;
  const m0 = Math.ceil(lookbackSec / 60);
  const m1 = Math.floor((tipTime - 30) / 60);
  const gaps = [];
  let cur = null;
  for (let m = m0; m <= m1; m++) {
    if ((map.get(m) || 0) < med * 0.3) {
      if (cur && cur[1] === m - 1) cur[1] = m;
      else gaps.push((cur = [m, m]));
    }
  }
  log(`PROD_MODE: lookback ${new Date(lookbackSec * 1000).toISOString()} -> ${new Date(m1 * 60000).toISOString()}, median=${med}/min, gap windows=${gaps.length}`);
  let queuedSlots = 0;
  let hasMoreGaps = false;
  for (const [a, b] of gaps) {
    if (queuedSlots >= MAX_SLOTS_PER_RUN) {
      hasMoreGaps = true;
      break;
    }
    const maxMinInChunk = Math.max(1, Math.floor((MAX_SLOTS_PER_RUN - queuedSlots) / 260));
    const bClamped = Math.min(b, a + maxMinInChunk - 1);
    if (bClamped < b) hasMoreGaps = true;
    const s0 = Math.max(first, (await slotAt(first, tip, a * 60)) - 2);
    const s1 = Math.min(tip, (await slotAt(first, tip, (bClamped + 1) * 60)) + 2);
    if (s1 >= s0) {
      targetRanges.push([s0, s1]);
      targetMsWindows.push([a * 60000, (bClamped + 1) * 60000]);
      queuedSlots += (s1 - s0 + 1);
      log(`  gap ${new Date(a * 60000).toISOString().slice(0, 16)} (+${bClamped - a + 1} min) -> slots ${s0}..${s1} (${s1 - s0 + 1} slots, cumulative=${queuedSlots})`);
    }
  }
  if (hasMoreGaps) {
    fs.writeFileSync('.has_more_gaps', '1');
    log(`Chunk cap (${MAX_SLOTS_PER_RUN} slots) reached; wrote .has_more_gaps to auto-chain next catchup run.`);
  } else if (fs.existsSync('.has_more_gaps')) {
    fs.unlinkSync('.has_more_gaps');
  }
} else {
  // Direct Brotli archive mode (MotherDuck paused/offline): detect missing complete UTC hours directly in OUT
  fs.mkdirSync(OUT, { recursive: true });
  const endHourSec = Math.floor((tipTime - 60) / 3600) * 3600;
  const startHourSec = Math.ceil(Math.max(firstTime + 60, endHourSec - MAX_GAP_HOURS * 3600) / 3600) * 3600;
  const missingHours = [];
  for (let hs = startHourSec; hs < endHourSec; hs += 3600) {
    const hName = new Date(hs * 1000).toISOString().slice(0, 13).replace(/[-T]/g, '');
    const tf = path.join(OUT, `ticks-${hName}.v2.br`);
    if (!fs.existsSync(tf) || fs.statSync(tf).size === 0) missingHours.push(hs);
  }
  // Merge consecutive missing hours (cap to 4h per run so job finishes well within timeout at <=32 RPS)
  const batchHours = missingHours.slice(0, 4);
  log(`DIRECT_ARCHIVE_MODE: window ${new Date(startHourSec * 1000).toISOString()} -> ${new Date(endHourSec * 1000).toISOString()}, missing=${missingHours.length}h, processing=${batchHours.length}h`);
  let cur = null;
  const hourGroups = [];
  for (const hs of batchHours) {
    if (cur && cur[1] === hs - 3600) cur[1] = hs;
    else hourGroups.push((cur = [hs, hs]));
  }
  for (const [hStart, hLast] of hourGroups) {
    const s0 = Math.max(first, (await slotAt(first, tip, hStart)) - 2);
    const s1 = Math.min(tip, (await slotAt(first, tip, hLast + 3600)) + 2);
    targetRanges.push([s0, s1]);
    log(`  direct hour gap ${new Date(hStart * 1000).toISOString().slice(0, 13)}Z..${new Date((hLast + 3600) * 1000).toISOString().slice(0, 13)}Z -> slots ${s0}..${s1}`);
  }
}

const allSlots = [];
for (const [a, b] of targetRanges) {
  for (let s = a; s <= b; s++) allSlots.push(s);
}

if (!allSlots.length) {
  log('No missing slots to fetch. Ensuring candle views exist...');
} else {
  // Deal slots in 50-slot interleaved chunks across workers for uniform load balance
  const workerSlots = Array.from({ length: WORKERS }, () => []);
  let chunkIdx = 0;
  for (let i = 0; i < allSlots.length; i += 50, chunkIdx++) {
    const target = workerSlots[chunkIdx % WORKERS];
    for (let j = i; j < Math.min(i + 50, allSlots.length); j++) target.push(allSlots[j]);
  }

  const reg = new Registry('registry.json', RPC);
  const candles = new Candles(1000);
  if (seedSolUsd > 0) candles.solUsd = seedSolUsd;

  const collected = [];
  const stats = Array.from({ length: WORKERS }, () => ({ doneBlocks: 0, skippedSlots: 0, errorSlots: 0, rpcCalls: 0 }));

  const tFetch0 = Date.now();
  log(`Spawning ${WORKERS} workers x ${CONC_PER_WORKER} conc (${WORKERS * CONC_PER_WORKER} total concurrent getBlock) for ${allSlots.length} slots...`);

  await Promise.all(
    workerSlots.map(
      (slots, wi) =>
        new Promise((resolve, reject) => {
          const w = new Worker(new URL('./batch-worker.mjs', import.meta.url), {
            workerData: { workerId: wi, slots, rpcUrl: RPC, conc: CONC_PER_WORKER },
          });
          w.on('message', (msg) => {
            if (msg.type === 'trades') {
              for (let k = 0; k < msg.trades.length; k++) collected.push(msg.trades[k]);
            } else if (msg.type === 'progress' || msg.type === 'done') {
              stats[wi] = { doneBlocks: msg.doneBlocks, skippedSlots: msg.skippedSlots, errorSlots: msg.errorSlots, rpcCalls: msg.rpcCalls };
            }
          });
          w.on('error', reject);
          w.on('exit', (code) => (code === 0 ? resolve() : reject(new Error(`worker ${wi} exited ${code}`))));
        })
    )
  );

  const fetchSec = (Date.now() - tFetch0) / 1000;
  const totBlocks = stats.reduce((s, x) => s + x.doneBlocks, 0);
  const totSkipped = stats.reduce((s, x) => s + x.skippedSlots, 0);
  const totErr = stats.reduce((s, x) => s + x.errorSlots, 0);
  const totRpc = stats.reduce((s, x) => s + x.rpcCalls, 0);
  log(`Fetch complete in ${fetchSec.toFixed(1)}s: ${totBlocks} blocks (${totSkipped} skipped slots, ${totErr} errs) | ${(allSlots.length / fetchSec).toFixed(1)} slots/s | ${(totBlocks / fetchSec).toFixed(1)} blk/s | ${(totRpc / fetchSec).toFixed(1)} rpc/s | raw trades=${collected.length}`);

  const tDecode0 = Date.now();
  collected.sort((a, b) => a[2] - b[2]);
  // Resolve all unknown pools & token decimals in chunks
  for (let i = 0; i < collected.length; i += 25000) {
    try {
      await reg.resolve(collected.slice(i, i + 25000).map((x) => x[0]));
    } catch (e) {
      log('registry chunk warn:', e.message);
    }
  }
  reg.save();

  for (let i = 0; i < collected.length; i++) {
    const [trade, ts] = collected[i];
    if (BENCH_MINUTES > 0 && (ts < windowStartMs || ts >= windowEndMs)) continue;
    if (BENCH_MINUTES === 0 && targetMsWindows.length && !targetMsWindows.some(([lo, hi]) => ts >= lo && ts < hi)) continue;
    candles.add(reg, trade, ts);
  }
  const ticks = candles.takeTicks();
  const decodeSec = (Date.now() - tDecode0) / 1000;
  const uniqueTokens = new Set(ticks.map((r) => r.mint)).size;
  log(`Decode + registry in ${decodeSec.toFixed(1)}s: ticks=${ticks.length}, uniqueTokens=${uniqueTokens}, skipped=${candles.skipped}, SOL/USD=${candles.solUsd.toFixed(2)}, bySource=${JSON.stringify(candles.byKind)}`);

  if (BENCH_MINUTES > 0) {
    // 1. Encode compressed ticks + 1m candles locally to measure exact output size
    const benchDir = 'bench-out';
    fs.mkdirSync(benchDir, { recursive: true });
    const dict = new MintDict(path.join(benchDir, 'mints.txt'));
    const cdict = new MintDict(path.join(benchDir, 'mints-1m.txt'));
    const tEnc0 = Date.now();
    const tickBuf = encodeTicksV2(ticks.map((r) => ({ ...r })), dict);
    const cm = new Map();
    for (const r of ticks) {
      const m = Math.floor(r.ts / 60000);
      const k = r.mint + '|' + m;
      const c = cm.get(k);
      if (!c) cm.set(k, { mint: r.mint, minute: m, o: r.p, h: r.p, l: r.p, c: r.p, v: 0, n: 1 });
      else {
        if (r.p > c.h) c.h = r.p;
        if (r.p < c.l) c.l = r.p;
        c.c = r.p;
        c.n++;
      }
    }
    const candleRows = [...cm.values()];
    const candleBuf = encodeCandlesV2(candleRows, cdict);
    const encSec = (Date.now() - tEnc0) / 1000;

    // 2. Compare directly against MotherDuck (Jenis 1: archive.yml) for the EXACT same time window
    const mdRow = (
      await db.runAndReadAll(`
        SELECT count(*)::BIGINT AS n, count(DISTINCT mint)::BIGINT AS tokens
        FROM solana_ticks.main.ticks
        WHERE ts >= ${windowStartMs} AND ts < ${windowEndMs}
      `)
    ).getRowObjects()[0];
    const mdTicks = Number(mdRow.n);
    const mdTokens = Number(mdRow.tokens);
    const totalSec = (Date.now() - tStart) / 1000;
    const summary = {
      mode: 'BENCH_2H_SIDE_BY_SIDE',
      windowStart: new Date(windowStartMs).toISOString(),
      windowEnd: new Date(windowEndMs).toISOString(),
      windowMinutes: BENCH_MINUTES,
      workers: WORKERS,
      concTotal: WORKERS * CONC_PER_WORKER,
      slotsTotal: allSlots.length,
      blocksFetched: totBlocks,
      skippedSlots: totSkipped,
      errorSlots: totErr,
      fetchSec: +fetchSec.toFixed(1),
      decodeSec: +decodeSec.toFixed(1),
      encodeSec: +encSec.toFixed(1),
      totalWallSec: +totalSec.toFixed(1),
      slotsPerSec: +(allSlots.length / fetchSec).toFixed(1),
      blocksPerSec: +(totBlocks / fetchSec).toFixed(1),
      jenis2_batch_ticks: ticks.length,
      jenis2_batch_tokens: uniqueTokens,
      jenis2_candles_1m: candleRows.length,
      jenis2_tick_file_MB: +(tickBuf.length / 1e6).toFixed(2),
      jenis2_candle1m_file_MB: +(candleBuf.length / 1e6).toFixed(2),
      jenis2_bytes_per_tick: +(tickBuf.length / Math.max(1, ticks.length)).toFixed(2),
      jenis1_archive_md_ticks: mdTicks,
      jenis1_archive_md_tokens: mdTokens,
      completeness_ratio_pct: +((ticks.length / Math.max(1, mdTicks)) * 100).toFixed(2),
      token_coverage_ratio_pct: +((uniqueTokens / Math.max(1, mdTokens)) * 100).toFixed(2),
      cicd_savings_pct: +((1 - totalSec / (BENCH_MINUTES * 60)) * 100).toFixed(2),
      bySource: candles.byKind,
    };
    console.log('=== BENCHMARK_SUMMARY_JSON ===');
    console.log(JSON.stringify(summary, null, 2));
    fs.rmSync(benchDir, { recursive: true, force: true });
  } else if (ticks.length) {
    if (db) {
      // Production (MotherDuck online): crash-safe DELETE only after fetch+decode succeed, then single atomic INSERT
      const f = `batch2h-${Date.now()}.csv.gz`;
      fs.writeFileSync(f, zlib.gzipSync(ticks.map((r) => `${r.mint},${r.ts},${r.p}`).join('\n')));
      const tMd0 = Date.now();
      for (const [lo, hi] of targetMsWindows) {
        await db.run(`DELETE FROM solana_ticks.main.ticks WHERE ts >= ${lo} AND ts < ${hi}`);
      }
      await db.run(`INSERT INTO solana_ticks.main.ticks SELECT * FROM read_csv('${f}', header=false, columns={'mint':'VARCHAR','ts':'BIGINT','p':'FLOAT'})`);
      fs.unlinkSync(f);
      log(`Inserted ${ticks.length} ticks (${uniqueTokens} tokens) into MotherDuck in ${((Date.now() - tMd0) / 1000).toFixed(1)}s`);
    }
    if (OUT && !db) {
      // Direct Brotli export per complete UTC hour into OUT (data/hourly) so zero hours are ever lost
      fs.mkdirSync(OUT, { recursive: true });
      const dict = new MintDict(path.join(OUT, 'mints.txt'));
      const cdict = new MintDict(path.join(OUT, 'mints-1m.txt'));
      const byHour = new Map();
      const maxCompleteHour = Math.floor((tipTime - 60) / 3600) * 3600000;
      for (const r of ticks) {
        const hMs = Math.floor(r.ts / 3600000) * 3600000;
        if (hMs >= maxCompleteHour) continue;
        let arr = byHour.get(hMs);
        if (!arr) { arr = []; byHour.set(hMs, arr); }
        arr.push(r);
      }
      const sum = [];
      for (const [hMs, hRows] of [...byHour.entries()].sort((a, b) => a[0] - b[0])) {
        const hName = new Date(hMs).toISOString().slice(0, 13).replace(/[-T]/g, '');
        const tf = path.join(OUT, `ticks-${hName}.v2.br`);
        if (fs.existsSync(tf) && fs.statSync(tf).size > 0) continue;
        const z = encodeTicksV2(hRows.map((x) => ({ ...x })), dict);
        fs.writeFileSync(tf, z);
        const cm = new Map();
        for (const t of hRows) {
          const m = Math.floor(t.ts / 60000);
          const k = t.mint + ' ' + m;
          const c = cm.get(k);
          if (!c) cm.set(k, { mint: t.mint, minute: m, o: t.p, h: t.p, l: t.p, c: t.p, v: 0, n: 1 });
          else { if (t.p > c.h) c.h = t.p; if (t.p < c.l) c.l = t.p; c.c = t.p; c.n++; }
        }
        const crow = [...cm.values()];
        const zc = encodeCandlesV2(crow, cdict);
        fs.writeFileSync(path.join(OUT, `candles1m-${hName}.v2.br`), zc);
        sum.push([hName, hRows.length, z.length, zc.length]);
        log(`Direct archived ${hName}: ticks=${hRows.length} (${(z.length / 1e6).toFixed(2)} MB), candles1m=${crow.length} (${(zc.length / 1e6).toFixed(2)} MB)`);
      }
      if (sum.length) {
        const sp = path.join(OUT, 'summary.csv');
        const old = fs.existsSync(sp) ? fs.readFileSync(sp, 'utf8').trim().split('\n').slice(1).filter((l) => l && !sum.some((x) => l.startsWith(x[0] + ','))) : [];
        fs.writeFileSync(sp, 'hour_utc,ticks,tick_bytes,candle1m_bytes\n' + [...old, ...sum.map((x) => x.join(','))].sort().join('\n') + '\n');
      }
    }
  }
}

// Always ensure zero-storage live candle views exist when MotherDuck is online
if (db) {
  await db.run(`
    CREATE OR REPLACE VIEW solana_ticks.main.candles_1m AS
    SELECT mint, (ts // 60000) * 60000 AS t_ms, arg_min(p, ts) AS o, max(p) AS h, min(p) AS l, arg_max(p, ts) AS c, count(*)::BIGINT AS trades
    FROM solana_ticks.main.ticks WHERE p > 0 GROUP BY mint, (ts // 60000)
  `);
  await db.run(`
    CREATE OR REPLACE VIEW solana_ticks.main.candles_5m AS
    SELECT mint, (ts // 300000) * 300000 AS t_ms, arg_min(p, ts) AS o, max(p) AS h, min(p) AS l, arg_max(p, ts) AS c, count(*)::BIGINT AS trades
    FROM solana_ticks.main.ticks WHERE p > 0 GROUP BY mint, (ts // 300000)
  `);
  await db.run(`
    CREATE OR REPLACE VIEW solana_ticks.main.candles_1h AS
    SELECT mint, (ts // 3600000) * 3600000 AS t_ms, arg_min(p, ts) AS o, max(p) AS h, min(p) AS l, arg_max(p, ts) AS c, count(*)::BIGINT AS trades
    FROM solana_ticks.main.ticks WHERE p > 0 GROUP BY mint, (ts // 3600000)
  `);
}
fs.writeFileSync('.sync_ok', '1');
log(`Done in ${((Date.now() - tStart) / 1000).toFixed(1)}s total`);
try { db?.closeSync?.(); } catch {}
try { mdInst?.closeSync?.(); } catch {}
process.exit(0);

