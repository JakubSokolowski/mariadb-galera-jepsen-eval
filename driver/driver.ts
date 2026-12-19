import mysql from "mysql2/promise";
import * as sdk from "@jakubsokolowski/savescum";
import { ElleHistory, type ElleOp } from "./elle.ts";

const DB_NODES = (process.env.DB_NODES ?? "db1:3306,db2:3306,db3:3306")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const WORKER_COUNT = 6;
const ACCOUNT_COUNT = 6;
const INITIAL_BALANCE = 1000;
const EXPECTED_TOTAL = ACCOUNT_COUNT * INITIAL_BALANCE;
const LIST_KEY_COUNT = 2;
const ELLE_KEY_COUNT = 6;

interface NodeSpec {
  addr: string;
  serviceName: string;
  host: string;
  port: number;
}

const nodes: NodeSpec[] = DB_NODES.map((addr) => {
  const [host, portStr] = addr.split(":");
  return {
    addr,
    serviceName: host.split(".")[0],
    host,
    port: Number(portStr ?? "3306"),
  };
});

async function connectNode(node: NodeSpec, timeoutMs = 1500): Promise<mysql.Connection | null> {
  try {
    const conn = await mysql.createConnection({
      host: node.host,
      port: node.port,
      user: "root",
      password: "",
      database: "evaldb",
      connectTimeout: timeoutMs,
    });
    return conn;
  } catch {
    return null;
  }
}

async function queryWithTimeout<T>(
  conn: mysql.Connection,
  sql: string,
  params: unknown[] = [],
  timeoutMs = 2000
): Promise<T | null> {
  try {
    const [rows] = await conn.query({ sql, values: params, timeout: timeoutMs });
    return rows as T;
  } catch {
    return null;
  }
}

async function safeEnd(conn: mysql.Connection | null): Promise<void> {
  if (!conn) return;
  try {
    conn.destroy();
  } catch {
    // ignore
  }
}

interface WsrepStatus {
  clusterSize: number;
  clusterStatus: string;
  localState: string;
  ready: boolean;
  lastCommitted: number;
}

async function getWsrepStatus(node: NodeSpec, timeoutMs = 1000): Promise<WsrepStatus | null> {
  const conn = await connectNode(node, timeoutMs);
  if (!conn) return null;
  try {
    const rows = await queryWithTimeout<Array<{ Variable_name: string; Value: string }>>(
      conn,
      "SHOW STATUS WHERE Variable_name IN ('wsrep_cluster_size','wsrep_cluster_status','wsrep_local_state_comment','wsrep_ready','wsrep_last_committed')",
      [],
      timeoutMs
    );
    if (!rows) return null;
    const map = new Map(rows.map((r) => [r.Variable_name, r.Value]));
    return {
      clusterSize: Number(map.get("wsrep_cluster_size") ?? "0"),
      clusterStatus: map.get("wsrep_cluster_status") ?? "",
      localState: map.get("wsrep_local_state_comment") ?? "",
      ready: map.get("wsrep_ready") === "ON",
      lastCommitted: Number(map.get("wsrep_last_committed") ?? "-1"),
    };
  } finally {
    await safeEnd(conn);
  }
}

let nonPrimaryStreak = 0;

// Standard Galera operator recovery: if a correlated all-node crash/power-loss leaves all
// reachable nodes stuck in Non-Primary without a Primary Component, bootstrap on the node
// with the highest wsrep_last_committed sequence number.
async function maybeRecoverPrimaryComponent(): Promise<void> {
  const statuses: Array<{ node: NodeSpec; st: WsrepStatus }> = [];
  for (const n of nodes) {
    const st = await getWsrepStatus(n, 600);
    if (st) statuses.push({ node: n, st });
  }
  if (statuses.length < 2) {
    nonPrimaryStreak = 0;
    return;
  }
  const anyPrimary = statuses.some((x) => x.st.clusterStatus === "Primary");
  if (anyPrimary) {
    nonPrimaryStreak = 0;
    return;
  }
  nonPrimaryStreak += 1;
  if (nonPrimaryStreak < 2) return;
  statuses.sort((a, b) => b.st.lastCommitted - a.st.lastCommitted);
  const best = statuses[0];
  const conn = await connectNode(best.node, 1000);
  if (!conn) return;
  try {
    await conn.query({
      sql: "SET GLOBAL wsrep_provider_options='pc.bootstrap=YES'",
      timeout: 1500,
    });
    nonPrimaryStreak = 0;
    sdk.reachable("galera_pc_bootstrap_recovered");
    console.log(
      `driver: pc.bootstrap=YES on ${best.node.addr} (last_committed=${best.st.lastCommitted})`
    );
  } catch {
    // ignore transient failure
  } finally {
    await safeEnd(conn);
  }
}

async function dumpDiag(tag: string): Promise<void> {
  for (const n of nodes) {
    const st = await getWsrepStatus(n, 800);
    if (!st) {
      console.error(`DIAG_GALERA[${tag}] ${n.addr} unreachable`);
    } else {
      console.error(
        `DIAG_GALERA[${tag}] ${n.addr} size=${st.clusterSize} status=${st.clusterStatus} state=${st.localState} ready=${st.ready}`
      );
    }
  }
}

async function waitForClusterReady(): Promise<void> {
  console.log(`driver: waiting for ${nodes.length}-node MariaDB Galera cluster`);
  for (let attempt = 1; attempt <= 240; attempt++) {
    let synced = 0;
    for (const n of nodes) {
      const st = await getWsrepStatus(n, 1000);
      if (st && st.ready && st.clusterStatus === "Primary" && st.clusterSize >= nodes.length && st.localState === "Synced") {
        synced += 1;
      }
    }
    if (synced === nodes.length) {
      console.log(`driver: ${nodes.length}-node Galera cluster Synced attempt=${attempt}`);
      return;
    }
    await Bun.sleep(250);
  }
  throw new Error("timed out waiting for MariaDB Galera cluster");
}

async function initSchema(): Promise<void> {
  const conn = await connectNode(nodes[0], 3000);
  if (!conn) throw new Error("failed connecting to db1 for schema init");
  try {
    await conn.query(`
      CREATE TABLE IF NOT EXISTS accounts (
        id INT PRIMARY KEY,
        balance BIGINT NOT NULL
      ) ENGINE=InnoDB
    `);
    await conn.query(`
      CREATE TABLE IF NOT EXISTS kv (
        k VARCHAR(64) PRIMARY KEY,
        val VARCHAR(128) NOT NULL,
        ver INT NOT NULL
      ) ENGINE=InnoDB
    `);
    await conn.query(`
      CREATE TABLE IF NOT EXISTS append_lists (
        list_key VARCHAR(64) PRIMARY KEY,
        vals LONGTEXT NOT NULL
      ) ENGINE=InnoDB
    `);
    await conn.query(`
      CREATE TABLE IF NOT EXISTS multi_rows (
        tx_id VARCHAR(64) NOT NULL,
        grp INT NOT NULL,
        seq INT NOT NULL,
        PRIMARY KEY (tx_id, grp)
      ) ENGINE=InnoDB
    `);
    await conn.query(`
      CREATE TABLE IF NOT EXISTS barrier_tbl (
        id INT PRIMARY KEY,
        seq BIGINT NOT NULL
      ) ENGINE=InnoDB
    `);
    await conn.query(`
      CREATE TABLE IF NOT EXISTS elle_lists (
        id INT PRIMARY KEY,
        vals LONGTEXT NOT NULL
      ) ENGINE=InnoDB
    `);

    for (let i = 1; i <= ACCOUNT_COUNT; i++) {
      await conn.query(
        "INSERT INTO accounts (id, balance) VALUES (?, ?) ON DUPLICATE KEY UPDATE balance = ?",
        [i, INITIAL_BALANCE, INITIAL_BALANCE]
      );
    }
    for (let i = 0; i < LIST_KEY_COUNT; i++) {
      await conn.query(
        "INSERT IGNORE INTO append_lists (list_key, vals) VALUES (?, '')",
        [`list_${i}`]
      );
    }
    for (let i = 0; i < ELLE_KEY_COUNT; i++) {
      await conn.query(
        "INSERT IGNORE INTO elle_lists (id, vals) VALUES (?, '')",
        [i]
      );
    }
    await conn.query(
      "INSERT INTO barrier_tbl (id, seq) VALUES (1, 0) ON DUPLICATE KEY UPDATE seq = seq"
    );
    console.log("driver: schema initialized");
  } finally {
    await safeEnd(conn);
  }
}

await waitForClusterReady();
await initSchema();

// Wait for schema to be visible on all nodes
for (const n of nodes) {
  for (let i = 0; i < 30; i++) {
    const conn = await connectNode(n, 1000);
    if (conn) {
      const rows = await queryWithTimeout<Array<{ c: number }>>(
        conn,
        "SELECT COUNT(*) AS c FROM accounts",
        [],
        1000
      );
      await safeEnd(conn);
      if (rows && Number(rows[0]?.c) === ACCOUNT_COUNT) break;
    }
    await Bun.sleep(100);
  }
}

const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting MariaDB Galera 12.1.2 ${prepared.engine} workload`);

// --- Ground-truth trackers ---

interface KvState {
  key: string;
  ackedVer: number;
  ackedVal: string;
}
let kvCounter = 0;
const workerKv: KvState[] = Array.from({ length: WORKER_COUNT + 1 }, (_, i) => ({
  key: `kv_w${i}_${++kvCounter}`,
  ackedVer: 0,
  ackedVal: "",
}));
const ackedKvMap = new Map<string, KvState>();

// Committed append tokens per list key (never deleted once COMMIT succeeds)
const committedListTokens = new Map<string, string[]>();
for (let i = 0; i < LIST_KEY_COUNT; i++) {
  committedListTokens.set(`list_${i}`, []);
}
let listSeq = 0;

// Committed and rolled-back multi-row transactions
const committedMultiTxns: string[] = [];
const rolledBackMultiTxns = new Set<string>();
let multiSeq = 0;
let wipeBusy = false;
const elleHistory = new ElleHistory();

function pickNode(): NodeSpec {
  return sdk.randomChoice(nodes);
}

async function quorumBarrier(): Promise<number | null> {
  for (let i = 0; i < nodes.length; i++) {
    const n = pickNode();
    const conn = await connectNode(n, 1500);
    if (!conn) continue;
    try {
      await conn.query({ sql: "UPDATE barrier_tbl SET seq = seq + 1 WHERE id = 1", timeout: 2000 });
      const [rows] = await conn.query({ sql: "SELECT seq FROM barrier_tbl WHERE id = 1", timeout: 1500 });
      const seq = Number((rows as Array<{ seq: number }>)[0]?.seq ?? 0);
      if (seq > 0) return seq;
    } catch {
      // retry next node
    } finally {
      await safeEnd(conn);
    }
  }
  return null;
}

// --- Operations ---

async function opBankTransfer(): Promise<void> {
  const fromId = sdk.randomInt(ACCOUNT_COUNT) + 1;
  let toId = sdk.randomInt(ACCOUNT_COUNT) + 1;
  if (toId === fromId) toId = (toId % ACCOUNT_COUNT) + 1;
  const amt = sdk.randomInt(50) + 1;
  const n = pickNode();
  const conn = await connectNode(n, 1500);
  if (!conn) return;
  try {
    await conn.query({ sql: "BEGIN", timeout: 1500 });
    const lo = Math.min(fromId, toId);
    const hi = Math.max(fromId, toId);
    const [rows] = await conn.query({
      sql: "SELECT id, balance FROM accounts WHERE id IN (?, ?) ORDER BY id FOR UPDATE",
      values: [lo, hi],
      timeout: 2000,
    });
    const list = rows as Array<{ id: number; balance: number }>;
    const fromRow = list.find((r) => Number(r.id) === fromId);
    if (!fromRow || Number(fromRow.balance) < amt) {
      await conn.query({ sql: "ROLLBACK", timeout: 1000 });
      return;
    }
    await conn.query({
      sql: "UPDATE accounts SET balance = balance - ? WHERE id = ?",
      values: [amt, fromId],
      timeout: 2000,
    });
    await conn.query({
      sql: "UPDATE accounts SET balance = balance + ? WHERE id = ?",
      values: [amt, toId],
      timeout: 2000,
    });
    await conn.query({ sql: "COMMIT", timeout: 2000 });
    sdk.reachable("bank_transfer_committed");
  } catch {
    try {
      await conn.query({ sql: "ROLLBACK", timeout: 800 });
    } catch {
      // ignore
    }
    sdk.reachable("bank_transfer_aborted");
  } finally {
    await safeEnd(conn);
  }
}

async function opKvWrite(workerId: number): Promise<void> {
  const rec = workerKv[workerId];
  const nextVer = rec.ackedVer + 1;
  const val = `v${nextVer}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const n = pickNode();
  const conn = await connectNode(n, 1500);
  if (!conn) return;
  try {
    await conn.query({
      sql: "INSERT INTO kv (k, val, ver) VALUES (?, ?, ?) ON DUPLICATE KEY UPDATE val = VALUES(val), ver = VALUES(ver)",
      values: [rec.key, val, nextVer],
      timeout: 2000,
    });
    rec.ackedVer = nextVer;
    rec.ackedVal = val;
    ackedKvMap.set(rec.key, { ...rec });
    sdk.reachable("kv_write_committed");
    sdk.explore("kv_acked_count", String(Math.min(40, ackedKvMap.size)));
  } catch {
    // Rotate to a fresh key on indeterminate failure so ackedVer stays strictly clean
    workerKv[workerId] = {
      key: `kv_w${workerId}_${++kvCounter}`,
      ackedVer: 0,
      ackedVal: "",
    };
    sdk.reachable("kv_write_failed");
  } finally {
    await safeEnd(conn);
  }
}

// Standard SQL read-modify-write append transaction (tests Snapshot Isolation / Repeatable Read P4 lost updates)
async function opListRmwAppend(workerId: number): Promise<void> {
  const key = `list_${sdk.randomInt(LIST_KEY_COUNT)}`;
  const tok = `t${++listSeq}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const n = pickNode();
  const conn = await connectNode(n, 1500);
  if (!conn) return;
  try {
    await conn.query({ sql: "BEGIN", timeout: 1500 });
    const [rows] = await conn.query({
      sql: "SELECT vals FROM append_lists WHERE list_key = ?",
      values: [key],
      timeout: 2000,
    });
    const cur = String((rows as Array<{ vals: string }>)[0]?.vals ?? "");
    // Realistic brief application think-time between SELECT and UPDATE so concurrent
    // transactions actually overlap on hot rows.
    await Bun.sleep(sdk.randomInt(6) + 2);
    const next = cur.length > 0 ? `${cur},${tok}` : tok;
    await conn.query({
      sql: "UPDATE append_lists SET vals = ? WHERE list_key = ?",
      values: [next, key],
      timeout: 2000,
    });
    await conn.query({ sql: "COMMIT", timeout: 2000 });
    committedListTokens.get(key)!.push(tok);
    sdk.reachable("list_rmw_committed");
    sdk.explore("list_rmw_count", String(Math.min(40, committedListTokens.get(key)!.length)));
  } catch {
    try {
      await conn.query({ sql: "ROLLBACK", timeout: 800 });
    } catch {
      // ignore
    }
    sdk.reachable("list_rmw_aborted");
  } finally {
    await safeEnd(conn);
  }
}

async function opMultiTxn(workerId: number): Promise<void> {
  const seq = ++multiSeq;
  const txId = `tx${seq}_w${workerId}_${sdk.randomU32().toString(16)}`;
  const doRollback = sdk.randomInt(3) === 0;
  const n = pickNode();
  const conn = await connectNode(n, 1500);
  if (!conn) return;
  try {
    await conn.query({ sql: "BEGIN", timeout: 1500 });
    await conn.query({
      sql: "INSERT INTO multi_rows (tx_id, grp, seq) VALUES (?, 1, ?)",
      values: [txId, seq],
      timeout: 2000,
    });
    await conn.query({
      sql: "INSERT INTO multi_rows (tx_id, grp, seq) VALUES (?, 2, ?)",
      values: [txId, seq],
      timeout: 2000,
    });
    if (doRollback) {
      await conn.query({ sql: "ROLLBACK", timeout: 1500 });
      rolledBackMultiTxns.add(txId);
      sdk.reachable("multi_txn_rolled_back");
    } else {
      await conn.query({ sql: "COMMIT", timeout: 2000 });
      committedMultiTxns.push(txId);
      sdk.reachable("multi_txn_committed");
    }
  } catch {
    try {
      await conn.query({ sql: "ROLLBACK", timeout: 800 });
    } catch {
      // ignore
    }
    sdk.reachable("multi_txn_aborted");
  } finally {
    await safeEnd(conn);
  }
}

// Generic Elle list-append multi-operation SQL transaction (2..4 random reads/appends per txn)
async function opElleTxn(): Promise<void> {
  const n = pickNode();
  const conn = await connectNode(n, 1500);
  if (!conn) return;
  const txId = elleHistory.allocTxId();
  const opCount = sdk.randomInt(3) + 2; // 2..4 ops
  const doRollback = sdk.randomInt(7) === 0;
  const ops: ElleOp[] = [];
  let inCommit = false;
  try {
    await conn.query({ sql: "BEGIN", timeout: 1500 });
    for (let i = 0; i < opCount; i++) {
      const key = sdk.randomInt(ELLE_KEY_COUNT);
      const isRead = sdk.randomInt(2) === 0;
      if (isRead) {
        const [rows] = await conn.query({
          sql: "SELECT vals FROM elle_lists WHERE id = ?",
          values: [key],
          timeout: 2000,
        });
        const raw = String((rows as Array<{ vals: string }>)[0]?.vals ?? "");
        ops.push({ kind: "r", key, val: elleHistory.parseList(raw) });
      } else {
        const v = elleHistory.allocVal();
        const vStr = String(v);
        await conn.query({
          sql: "UPDATE elle_lists SET vals = IF(vals = '', ?, CONCAT(vals, ',', ?)) WHERE id = ?",
          values: [vStr, vStr, key],
          timeout: 2000,
        });
        ops.push({ kind: "a", key, val: v });
      }
      if (i + 1 < opCount) {
        await Bun.sleep(sdk.randomInt(4) + 1);
      }
    }
    if (doRollback) {
      await conn.query({ sql: "ROLLBACK", timeout: 1500 });
      elleHistory.recordTx({ id: txId, node: n.addr, status: "aborted", ops });
      sdk.reachable("elle_txn_rolled_back");
    } else {
      inCommit = true;
      await conn.query({ sql: "COMMIT", timeout: 2000 });
      elleHistory.recordTx({ id: txId, node: n.addr, status: "committed", ops });
      sdk.reachable("elle_txn_committed");
      sdk.explore("elle_committed_count", String(Math.min(60, elleHistory.txs.size)));
    }
  } catch {
    if (inCommit) {
      // Transport/timeout during COMMIT is indeterminate: never mark aborted to avoid G1a false positives
      elleHistory.recordTx({ id: txId, node: n.addr, status: "indeterminate", ops });
      sdk.reachable("elle_txn_indeterminate");
    } else {
      try {
        await conn.query({ sql: "ROLLBACK", timeout: 800 });
      } catch {
        // ignore
      }
      elleHistory.recordTx({ id: txId, node: n.addr, status: "aborted", ops });
      sdk.reachable("elle_txn_aborted");
    }
  } finally {
    await safeEnd(conn);
  }
}

async function opNodeWipeRejoin(): Promise<void> {
  if (wipeBusy) return;
  wipeBusy = true;
  try {
    let syncedCount = 0;
    for (const n of nodes) {
      const st = await getWsrepStatus(n, 800);
      if (st && st.ready && st.clusterStatus === "Primary" && st.clusterSize >= 3 && st.localState === "Synced") {
        syncedCount += 1;
      }
    }
    if (syncedCount < 3) return;
    const victim = sdk.randomChoice(nodes.slice(1)); // db2 or db3
    const wiped = await sdk.wipeRestart(victim.serviceName);
    sdk.always("sql_wipe_restart_ok", wiped, `service=${victim.serviceName}`);
    if (wiped) {
      sdk.reachable("galera_wipe_restart_ok");
      sdk.explore("galera_lifecycle", `wipe_${victim.serviceName}`);
      for (let i = 0; i < 30; i++) {
        await Bun.sleep(200);
        const st = await getWsrepStatus(victim, 800);
        if (st && st.ready && st.clusterSize >= 3 && st.localState === "Synced") {
          sdk.reachable("galera_sst_rejoined");
          break;
        }
      }
    }
  } finally {
    wipeBusy = false;
  }
}

async function opVerify(): Promise<void> {
  await maybeRecoverPrimaryComponent();
  const n = pickNode();
  const conn = await connectNode(n, 1500);
  if (!conn) return;
  try {
    // 1. Bank total conservation inside a single Repeatable Read transaction
    await conn.query({ sql: "BEGIN", timeout: 1500 });
    const [sumRows] = await conn.query({
      sql: "SELECT SUM(balance) AS total, MIN(balance) AS minb FROM accounts",
      timeout: 2000,
    });
    await conn.query({ sql: "COMMIT", timeout: 1500 });
    const total = Number((sumRows as Array<{ total: number; minb: number }>)[0]?.total ?? -1);
    const minb = Number((sumRows as Array<{ total: number; minb: number }>)[0]?.minb ?? -1);
    const conserved = total === EXPECTED_TOTAL && minb >= 0;
    sdk.always("sql_bank_conservation", conserved, `total=${total}_min=${minb}_node=${n.addr}`);
    if (!conserved) {
      console.error(`DEFECT sql_bank_conservation total=${total} min=${minb} node=${n.addr}`);
      await dumpDiag("bank_conservation");
      await sdk.flush();
    } else {
      sdk.reachable("bank_verified");
    }

    // 2. KV monotonicity (default read) + durability after quorum barrier
    if (ackedKvMap.size > 0) {
      const keys = Array.from(ackedKvMap.keys());
      const key = keys[sdk.randomInt(keys.length)];
      const exp = ackedKvMap.get(key)!;
      const [rows] = await conn.query({
        sql: "SELECT val, ver FROM kv WHERE k = ?",
        values: [key],
        timeout: 1500,
      });
      const row = (rows as Array<{ val: string; ver: number }>)[0];
      const gotVer = row ? Number(row.ver) : 0;
      if (!row || gotVer < exp.ackedVer) {
        sdk.always("sql_kv_no_stale_read", false, `key=${key}_exp=${exp.ackedVer}_got=${gotVer}_node=${n.addr}`);
        console.error(`DEFECT sql_kv_no_stale_read key=${key} exp=${exp.ackedVer} got=${gotVer} node=${n.addr}`);
        await dumpDiag(`kv_stale_${key}`);
        await sdk.flush();

        // Confirm whether this is permanent data loss after a quorum write barrier + wsrep_sync_wait=1
        const barrier = await quorumBarrier();
        if (barrier !== null) {
          const c2 = await connectNode(pickNode(), 1500);
          if (c2) {
            try {
              await c2.query({ sql: "SET SESSION wsrep_sync_wait = 1", timeout: 1500 });
              const [rows2] = await c2.query({
                sql: "SELECT ver FROM kv WHERE k = ?",
                values: [key],
                timeout: 2000,
              });
              const gotVer2 = (rows2 as Array<{ ver: number }>)[0]
                ? Number((rows2 as Array<{ ver: number }>)[0].ver)
                : 0;
              const durable = gotVer2 >= exp.ackedVer;
              sdk.always("sql_kv_durable", durable, `key=${key}_exp=${exp.ackedVer}_got2=${gotVer2}_barrier=${barrier}`);
              if (!durable) {
                console.error(`DEFECT sql_kv_durable key=${key} exp=${exp.ackedVer} got2=${gotVer2} after barrier=${barrier}`);
                await dumpDiag(`kv_lost_${key}`);
                await sdk.flush();
              }
            } catch {
              // ignore transport failure during barrier verify
            } finally {
              await safeEnd(c2);
            }
          }
        }
      } else {
        sdk.always("sql_kv_no_stale_read", true);
        sdk.always("sql_kv_durable", true);
        sdk.reachable("kv_verified");
      }
    }

    // 3. RMW Append list: check for Lost Updates (P4) or committed data loss after quorum barrier
    const nonEmptyListKeys = Array.from(committedListTokens.entries()).filter(([, v]) => v.length > 0);
    if (nonEmptyListKeys.length > 0) {
      const [key, expectedTokens] = nonEmptyListKeys[sdk.randomInt(nonEmptyListKeys.length)];
      const snapshotExpected = [...expectedTokens];
      const [rows] = await conn.query({
        sql: "SELECT vals FROM append_lists WHERE list_key = ?",
        values: [key],
        timeout: 1500,
      });
      const raw = String((rows as Array<{ vals: string }>)[0]?.vals ?? "");
      const elems = new Set(raw ? raw.split(",") : []);
      const missing = snapshotExpected.find((t) => !elems.has(t));
      if (missing) {
        // Confirm after quorum barrier + wsrep_sync_wait=1 so transient async apply lag is excluded
        const barrier = await quorumBarrier();
        if (barrier !== null) {
          const c2 = await connectNode(pickNode(), 1500);
          if (c2) {
            try {
              await c2.query({ sql: "SET SESSION wsrep_sync_wait = 1", timeout: 1500 });
              const [rows2] = await c2.query({
                sql: "SELECT vals FROM append_lists WHERE list_key = ?",
                values: [key],
                timeout: 2000,
              });
              const raw2 = String((rows2 as Array<{ vals: string }>)[0]?.vals ?? "");
              const elems2 = new Set(raw2 ? raw2.split(",") : []);
              const stillMissing = !elems2.has(missing);
              sdk.always(
                "sql_no_lost_update_rmw",
                !stillMissing,
                `key=${key}_missing=${missing}_present=${elems2.size}_expected=${snapshotExpected.length}_barrier=${barrier}`
              );
              if (stillMissing) {
                console.error(
                  `DEFECT sql_no_lost_update_rmw key=${key} committed token ${missing} lost (present=${elems2.size}/${snapshotExpected.length}) after barrier=${barrier}`
                );
                await dumpDiag(`lost_update_${key}`);
                await sdk.flush();
              }
            } catch {
              // ignore
            } finally {
              await safeEnd(c2);
            }
          }
        }
      } else {
        sdk.always("sql_no_lost_update_rmw", true);
        sdk.reachable("list_rmw_verified");
      }
    }

    // 4. Multi-row atomicity & durability + G1a aborted-read check
    if (committedMultiTxns.length > 0) {
      const txId = committedMultiTxns[sdk.randomInt(committedMultiTxns.length)];
      const [rows] = await conn.query({
        sql: "SELECT grp FROM multi_rows WHERE tx_id = ?",
        values: [txId],
        timeout: 1500,
      });
      const cnt = (rows as Array<{ grp: number }>).length;
      if (cnt === 1) {
        sdk.always("sql_multi_atomic_durable", false, `tx=${txId}_fractured_cnt=1_node=${n.addr}`);
        console.error(`DEFECT sql_multi_atomic_durable fractured read tx=${txId} cnt=1 node=${n.addr}`);
        await dumpDiag("multi_fractured");
        await sdk.flush();
      } else if (cnt === 0) {
        const barrier = await quorumBarrier();
        if (barrier !== null) {
          const c2 = await connectNode(pickNode(), 1500);
          if (c2) {
            try {
              await c2.query({ sql: "SET SESSION wsrep_sync_wait = 1", timeout: 1500 });
              const [rows2] = await c2.query({
                sql: "SELECT grp FROM multi_rows WHERE tx_id = ?",
                values: [txId],
                timeout: 2000,
              });
              const cnt2 = (rows2 as Array<{ grp: number }>).length;
              const ok = cnt2 === 2;
              sdk.always("sql_multi_atomic_durable", ok, `tx=${txId}_cnt2=${cnt2}_barrier=${barrier}`);
              if (!ok) {
                console.error(`DEFECT sql_multi_atomic_durable tx=${txId} cnt2=${cnt2} after barrier=${barrier}`);
                await dumpDiag("multi_lost");
                await sdk.flush();
              }
            } catch {
              // ignore
            } finally {
              await safeEnd(c2);
            }
          }
        }
      } else {
        sdk.always("sql_multi_atomic_durable", true);
        sdk.reachable("multi_verified");
      }
    }

    if (rolledBackMultiTxns.size > 0) {
      const rbList = Array.from(rolledBackMultiTxns);
      const txId = rbList[sdk.randomInt(rbList.length)];
      const [rows] = await conn.query({
        sql: "SELECT grp FROM multi_rows WHERE tx_id = ?",
        values: [txId],
        timeout: 1500,
      });
      const leaked = (rows as Array<{ grp: number }>).length > 0;
      sdk.always("sql_no_aborted_write", !leaked, `tx=${txId}_node=${n.addr}`);
      if (leaked) {
        console.error(`DEFECT sql_no_aborted_write rolled-back tx=${txId} visible on ${n.addr}`);
        await dumpDiag("aborted_write");
        await sdk.flush();
      } else {
        sdk.reachable("aborted_write_verified");
      }
    }

    // 5. Generic Elle list-append isolation & durability verification
    if (elleHistory.txs.size > 0) {
      const [elleRows] = await conn.query({
        sql: "SELECT id, vals FROM elle_lists",
        timeout: 1500,
      });
      const snapshots = new Map<number, number[]>();
      for (const row of elleRows as Array<{ id: number; vals: string }>) {
        snapshots.set(Number(row.id), elleHistory.parseList(String(row.vals ?? "")));
      }
      const findings = elleHistory.analyze(snapshots);
      const findByKinds = (kinds: string[]) => findings.find((f) => kinds.includes(f.kind));

      const g0 = findByKinds(["g0_duplicate", "g0_divergent_history"]);
      sdk.always("elle_no_g0", !g0, g0 ? `${g0.kind}:${g0.detail}` : undefined);
      const g1a = findByKinds(["g1a_aborted_read"]);
      sdk.always("elle_no_g1a", !g1a, g1a?.detail);
      const p2 = findByKinds(["p2_non_repeatable_read"]);
      sdk.always("elle_no_p2", !p2, p2?.detail);
      const p4 = findByKinds(["p4_lost_update"]);
      sdk.always("elle_no_p4_lost_update", !p4, p4?.detail);
      const siCycle = findByKinds(["g1c_circular_flow", "g_single_read_skew"]);
      sdk.always("elle_no_si_cycle", !siCycle, siCycle ? `${siCycle.kind}:${siCycle.detail}` : undefined);

      const g2 = findByKinds(["g2_write_skew"]);
      if (g2) {
        sdk.reachable("elle_g2_write_skew");
        sdk.explore("elle_anomaly", "g2_write_skew");
      }

      if (g0 || g1a || p2 || p4 || siCycle) {
        for (const f of findings) {
          console.error(`DEFECT elle_${f.kind} ${f.detail}`);
        }
        await dumpDiag("elle_isolation");
        await sdk.flush();
      } else {
        sdk.reachable("elle_verified");
      }

      // Check durability of committed Elle appends after quorum barrier + wsrep_sync_wait=1
      let missingPair: { key: number; val: number } | null = null;
      for (const [k, vals] of elleHistory.committedAppendsByKey.entries()) {
        const curSet = new Set(snapshots.get(k) ?? []);
        for (const v of vals) {
          if (!curSet.has(v)) {
            missingPair = { key: k, val: v };
            break;
          }
        }
        if (missingPair) break;
      }
      if (missingPair) {
        const barrier = await quorumBarrier();
        if (barrier !== null) {
          const c2 = await connectNode(pickNode(), 1500);
          if (c2) {
            try {
              await c2.query({ sql: "SET SESSION wsrep_sync_wait = 1", timeout: 1500 });
              const [rows2] = await c2.query({
                sql: "SELECT vals FROM elle_lists WHERE id = ?",
                values: [missingPair.key],
                timeout: 2000,
              });
              const cur2 = new Set(
                elleHistory.parseList(String((rows2 as Array<{ vals: string }>)[0]?.vals ?? ""))
              );
              const durable = cur2.has(missingPair.val);
              sdk.always(
                "elle_committed_durable",
                durable,
                `key=${missingPair.key}_missingVal=${missingPair.val}_present=${cur2.size}_barrier=${barrier}`
              );
              if (!durable) {
                console.error(
                  `DEFECT elle_committed_durable key=${missingPair.key} missingVal=${missingPair.val} after barrier=${barrier}`
                );
                await dumpDiag("elle_lost_write");
                await sdk.flush();
              }
            } catch {
              // ignore transport failure during barrier verify
            } finally {
              await safeEnd(c2);
            }
          }
        }
      } else {
        sdk.always("elle_committed_durable", true);
      }
    }
  } catch {
    // ignore transient fault errors on verify socket
  } finally {
    await safeEnd(conn);
  }
}

const WORKLOAD_FEATURES = [
  "bank_transfer",
  "kv_write",
  "list_rmw_append",
  "multi_txn",
  "elle_txn",
  "node_wipe_rejoin",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  while (true) {
    const weighted: Array<readonly [number, () => Promise<void>]> = [];
    if (enabled.bank_transfer) weighted.push([14, () => opBankTransfer()]);
    if (enabled.kv_write) weighted.push([16, () => opKvWrite(workerId)]);
    if (enabled.list_rmw_append) weighted.push([14, () => opListRmwAppend(workerId)]);
    if (enabled.multi_txn) weighted.push([10, () => opMultiTxn(workerId)]);
    if (enabled.elle_txn) weighted.push([30, () => opElleTxn()]);
    if (enabled.node_wipe_rejoin) weighted.push([4, () => opNodeWipeRejoin()]);
    weighted.push([12, () => opVerify()]);
    const action = sdk.drawWeighted(weighted);
    await action();
    await Bun.sleep(sdk.randomInt(8) + 1);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn = Object.fromEntries(
    WORKLOAD_FEATURES.map((f) => [f, true])
  ) as Record<WorkloadFeature, boolean>;
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, allOn))
  );
} else {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 2,
    allOnProbability: 0.25,
    probabilities: { elle_txn: 0.85, list_rmw_append: 0.7, kv_write: 0.7 },
  });
  await Promise.all(
    Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i + 1, features))
  );
}
