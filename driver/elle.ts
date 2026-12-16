// Generic Elle list-append transactional history & dependency-graph checker
// (Alvaro & Kingsbury, "Elle: Inferring Isolation Anomalies from Experimental Observations", VLDB 2020).
//
// Soundness invariants (zero false positives):
// - Every append uses a globally unique positive integer.
// - Transactions are marked "aborted" ONLY on confirmed ROLLBACK or pre-COMMIT SQL error
//   (transport/timeout errors during COMMIT are marked "indeterminate").
// - Hard isolation assertions check violations of Snapshot Isolation / Repeatable Read:
//   G0 (divergent/duplicate lists), G1a (aborted read), G1c (ww/wr cycle),
//   P4 / G-SIb (same-key rw+ww lost update), G-single (single-rw cycle), and P2 (non-repeatable read).
// - Pure rw-only cycles (G2-item write skew) are reported separately as reachable telemetry.

export type ElleOp =
  | { kind: "r"; key: number; val: number[] }
  | { kind: "a"; key: number; val: number };

export type ElleTxStatus = "committed" | "aborted" | "indeterminate";

export interface ElleTx {
  id: number;
  node: string;
  status: ElleTxStatus;
  ops: ElleOp[];
}

export type ElleEdgeKind = "ww" | "wr" | "rw";

export interface ElleFinding {
  kind:
    | "g0_duplicate"
    | "g0_divergent_history"
    | "g1a_aborted_read"
    | "p2_non_repeatable_read"
    | "p4_lost_update"
    | "g1c_circular_flow"
    | "g_single_read_skew"
    | "g2_write_skew";
  detail: string;
}

export class ElleHistory {
  private nextTxId = 1;
  private nextVal = 1;
  readonly txs = new Map<number, ElleTx>();
  readonly valToTx = new Map<number, number>();
  readonly committedAppendsByKey = new Map<number, number[]>();

  allocTxId(): number {
    return this.nextTxId++;
  }

  allocVal(): number {
    return this.nextVal++;
  }

  recordTx(tx: ElleTx): void {
    this.txs.set(tx.id, tx);
    for (const op of tx.ops) {
      if (op.kind === "a") {
        this.valToTx.set(op.val, tx.id);
        if (tx.status === "committed") {
          let list = this.committedAppendsByKey.get(op.key);
          if (!list) {
            list = [];
            this.committedAppendsByKey.set(op.key, list);
          }
          list.push(op.val);
        }
      }
    }
  }

  parseList(raw: string): number[] {
    if (!raw || raw.trim().length === 0) return [];
    const out: number[] = [];
    for (const part of raw.split(",")) {
      const trimmed = part.trim();
      if (!trimmed) continue;
      const n = Number(trimmed);
      if (Number.isInteger(n) && n > 0) out.push(n);
    }
    return out;
  }

  analyze(extraSnapshots: Map<number, number[]> = new Map()): ElleFinding[] {
    const findings: ElleFinding[] = [];
    const seenKinds = new Set<ElleFinding["kind"]>();
    const addFinding = (f: ElleFinding) => {
      if (!seenKinds.has(f.kind)) {
        seenKinds.add(f.kind);
        findings.push(f);
      }
    };

    // Collect all observed lists per key (from committed txns + latest DB snapshots)
    const listsByKey = new Map<number, Array<{ txId: number | null; list: number[] }>>();
    const pushList = (key: number, txId: number | null, list: number[]) => {
      let arr = listsByKey.get(key);
      if (!arr) {
        arr = [];
        listsByKey.set(key, arr);
      }
      arr.push({ txId, list });
    };

    for (const [key, list] of extraSnapshots.entries()) {
      pushList(key, null, list);
    }

    for (const tx of this.txs.values()) {
      if (tx.status !== "committed") continue;
      const prevReadNoWrite = new Map<number, number[]>();
      for (const op of tx.ops) {
        if (op.kind === "r") {
          pushList(op.key, tx.id, op.val);
          const prev = prevReadNoWrite.get(op.key);
          if (prev && !arraysEqual(prev, op.val)) {
            addFinding({
              kind: "p2_non_repeatable_read",
              detail: `tx=${tx.id}_key=${op.key}_r1=${prev.length}_r2=${op.val.length}_node=${tx.node}`,
            });
          }
          prevReadNoWrite.set(op.key, op.val);
        } else {
          // Own write invalidates pure non-repeatable-read comparison for this key
          prevReadNoWrite.delete(op.key);
        }
      }
    }

    // Check G1a (aborted reads), G0 (duplicate elements & divergent prefixes), and derive longest valid version per key
    const finalListByKey = new Map<number, number[]>();

    for (const [key, obs] of listsByKey.entries()) {
      // 1. Check duplicates & aborted values inside every observed list
      for (const { txId, list } of obs) {
        const seen = new Set<number>();
        for (const v of list) {
          if (seen.has(v)) {
            addFinding({
              kind: "g0_duplicate",
              detail: `key=${key}_dupVal=${v}_reader=${txId ?? "verify"}`,
            });
          }
          seen.add(v);
          const wTxId = this.valToTx.get(v);
          if (wTxId !== undefined) {
            const wTx = this.txs.get(wTxId);
            if (wTx && wTx.status === "aborted") {
              addFinding({
                kind: "g1a_aborted_read",
                detail: `key=${key}_abortedVal=${v}_writerTx=${wTxId}_reader=${txId ?? "verify"}`,
              });
            }
          }
        }
      }

      // 2. Prefix compatibility across all observed lists for this key
      const sorted = [...obs].sort((a, b) => a.list.length - b.list.length);
      let longest: number[] = [];
      let prefixOk = true;
      for (const item of sorted) {
        if (!isPrefix(longest, item.list)) {
          prefixOk = false;
          addFinding({
            kind: "g0_divergent_history",
            detail: `key=${key}_lenA=${longest.length}_lenB=${item.list.length}_a=${longest.slice(-3).join(".")}_b=${item.list.slice(-3).join(".")}`,
          });
          break;
        }
        longest = item.list;
      }
      if (prefixOk && longest.length > 0) {
        finalListByKey.set(key, longest);
      }
    }

    // Build directed dependency graph over transactions: adj[u] -> Map<v, Set<ElleEdgeKind>>
    const adj = new Map<number, Map<number, Set<ElleEdgeKind>>>();
    const addEdge = (u: number, v: number, kind: ElleEdgeKind) => {
      if (u === v) return;
      let neighbors = adj.get(u);
      if (!neighbors) {
        neighbors = new Map();
        adj.set(u, neighbors);
      }
      let kinds = neighbors.get(v);
      if (!kinds) {
        kinds = new Set();
        neighbors.set(v, kinds);
      }
      kinds.add(kind);
    };

    // ww edges from final version order per key
    const wwPairsByKey = new Map<number, Set<string>>();
    for (const [key, finalList] of finalListByKey.entries()) {
      const pairs = new Set<string>();
      wwPairsByKey.set(key, pairs);
      for (let i = 0; i + 1 < finalList.length; i++) {
        const t1 = this.valToTx.get(finalList[i]);
        const t2 = this.valToTx.get(finalList[i + 1]);
        if (t1 !== undefined && t2 !== undefined && t1 !== t2) {
          addEdge(t1, t2, "ww");
          pairs.add(`${t1}->${t2}`);
        }
      }
    }

    // wr and rw edges from committed transaction reads
    for (const tx of this.txs.values()) {
      if (tx.status !== "committed") continue;
      for (const op of tx.ops) {
        if (op.kind !== "r") continue;
        const finalList = finalListByKey.get(op.key);
        // wr edge: last element in op.val written by another transaction
        for (let i = op.val.length - 1; i >= 0; i--) {
          const writer = this.valToTx.get(op.val[i]);
          if (writer !== undefined && writer !== tx.id) {
            addEdge(writer, tx.id, "wr");
            break;
          }
        }
        // rw anti-dependency edge: next element in finalList after the prefix read by tx
        if (finalList && op.val.length < finalList.length && isPrefix(op.val, finalList)) {
          const nextVal = finalList[op.val.length];
          const nextWriter = this.valToTx.get(nextVal);
          if (nextWriter !== undefined && nextWriter !== tx.id) {
            addEdge(tx.id, nextWriter, "rw");
            // Direct P4 (Lost Update / G-SIb) check: tx read before nextWriter on op.key,
            // AND tx also wrote to op.key AFTER nextWriter in finalList!
            const txAppendedThisKey = tx.ops.some((o) => o.kind === "a" && o.key === op.key);
            if (txAppendedThisKey) {
              const nextIdx = op.val.length;
              for (const ao of tx.ops) {
                if (ao.kind === "a" && ao.key === op.key) {
                  const myIdx = finalList.indexOf(ao.val);
                  if (myIdx > nextIdx) {
                    addFinding({
                      kind: "p4_lost_update",
                      detail: `key=${op.key}_tx=${tx.id}_readLen=${op.val.length}_missedTx=${nextWriter}_myVal=${ao.val}_myIdx=${myIdx}_node=${tx.node}`,
                    });
                  }
                }
              }
            }
          }
        }
      }
    }

    // 1. Check G1c (cycle using ONLY ww and wr edges)
    const g1c = findCycle(adj, (kinds) => kinds.has("ww") || kinds.has("wr"));
    if (g1c) {
      addFinding({
        kind: "g1c_circular_flow",
        detail: `cycle=${g1c.join("->")}`,
      });
    }

    // 2. Check G-single / SI anomaly (cycle with at most 1 rw edge and >= 1 ww/wr edge)
    const gSingle = findBoundedRwCycle(adj, 1);
    if (gSingle) {
      addFinding({
        kind: "g_single_read_skew",
        detail: `cycle=${gSingle.join("->")}`,
      });
    } else if (!seenKinds.has("g1c_circular_flow")) {
      // 3. Check G2-item (any general cycle with >= 2 rw edges)
      const g2 = findCycle(adj, () => true);
      if (g2) {
        addFinding({
          kind: "g2_write_skew",
          detail: `cycle=${g2.join("->")}`,
        });
      }
    }

    return findings;
  }
}

function arraysEqual(a: number[], b: number[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) {
    if (a[i] !== b[i]) return false;
  }
  return true;
}

function isPrefix(shorter: number[], longer: number[]): boolean {
  if (shorter.length > longer.length) return false;
  for (let i = 0; i < shorter.length; i++) {
    if (shorter[i] !== longer[i]) return false;
  }
  return true;
}

function findCycle(
  adj: Map<number, Map<number, Set<ElleEdgeKind>>>,
  allowEdge: (kinds: Set<ElleEdgeKind>) => boolean
): number[] | null {
  const color = new Map<number, 0 | 1 | 2>();
  const parent = new Map<number, number>();

  for (const start of adj.keys()) {
    if ((color.get(start) ?? 0) !== 0) continue;
    const stack: Array<{ node: number; iter: Iterator<[number, Set<ElleEdgeKind>]> }> = [];
    color.set(start, 1);
    stack.push({ node: start, iter: (adj.get(start) ?? new Map()).entries() });

    while (stack.length > 0) {
      const top = stack[stack.length - 1];
      const next = top.iter.next();
      if (next.done) {
        color.set(top.node, 2);
        stack.pop();
        continue;
      }
      const [nbr, kinds] = next.value;
      if (!allowEdge(kinds)) continue;
      const c = color.get(nbr) ?? 0;
      if (c === 1) {
        const cycle = [nbr];
        let cur = top.node;
        while (cur !== nbr && cycle.length < 32) {
          cycle.push(cur);
          cur = parent.get(cur) ?? nbr;
        }
        cycle.push(nbr);
        cycle.reverse();
        return cycle;
      }
      if (c === 0) {
        parent.set(nbr, top.node);
        color.set(nbr, 1);
        stack.push({ node: nbr, iter: (adj.get(nbr) ?? new Map()).entries() });
      }
    }
  }
  return null;
}

// Finds a directed cycle containing at most `maxRw` rw-only edges (and at least one ww/wr edge)
// via BFS from each rw edge (or bounded shortest-path search), keeping O(V * E) fast for <=500 txns.
function findBoundedRwCycle(
  adj: Map<number, Map<number, Set<ElleEdgeKind>>>,
  maxRw: number
): number[] | null {
  if (maxRw !== 1) return null;
  for (const [u, neighbors] of adj.entries()) {
    for (const [v, kinds] of neighbors.entries()) {
      if (!kinds.has("rw")) continue;
      // Search for a path v -> ... -> u using ONLY ww/wr edges
      const prev = new Map<number, number>();
      const queue: number[] = [v];
      prev.set(v, -1);
      let head = 0;
      while (head < queue.length) {
        const cur = queue[head++];
        const out = adj.get(cur);
        if (!out) continue;
        for (const [nxt, nKinds] of out.entries()) {
          if (!nKinds.has("ww") && !nKinds.has("wr")) continue;
          if (nxt === u) {
            const path = [u];
            let p = cur;
            while (p !== -1 && path.length < 32) {
              path.push(p);
              p = prev.get(p) ?? -1;
            }
            path.push(u);
            path.reverse();
            return path;
          }
          if (!prev.has(nxt)) {
            prev.set(nxt, cur);
            queue.push(nxt);
          }
        }
      }
    }
  }
  return null;
}
