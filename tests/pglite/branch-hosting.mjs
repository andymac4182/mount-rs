// Run against a private, writable directory. This embeds PGlite *on* the
// mount, independently of the PostgreSQL-wire metadata provider tests.
import assert from "node:assert/strict";
import { fork } from "node:child_process";
import { createHash } from "node:crypto";
import {
  closeSync,
  fsyncSync,
  lstatSync,
  mkdirSync,
  openSync,
  readdirSync,
  readFileSync,
  rmdirSync,
  writeFileSync,
} from "node:fs";
import { join, resolve } from "node:path";
import { parseArgs } from "node:util";
import { PGlite } from "@electric-sql/pglite";
import { amcheck } from "@electric-sql/pglite/contrib/amcheck";
import { NodeFS } from "@electric-sql/pglite/nodefs";

const stages = new Map([
  ["seed", ["uncommitted", "committed", "verify"]],
  ["verify", ["verify"]],
  ["mutate", ["mutate"]],
  ["verify-mutated", ["verify-mutated"]],
  ["bench", ["bench", "verify-bench"]],
]);
const crashStages = new Set(["uncommitted", "committed", "bench"]);
const marker = "mount-rs PGlite hosting test v1\n";

function syncPath(path) {
  const fd = openSync(path, "r");
  try {
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
}

// initdb extracts a tar archive without PostgreSQL issuing its usual fsyncs.
function syncBootstrap(path) {
  for (const entry of readdirSync(path, { withFileTypes: true })) {
    const child = join(path, entry.name);
    if (entry.isDirectory()) {
      syncBootstrap(child);
    } else {
      assert(entry.isFile(), "unexpected initdb entry: " + child);
      syncPath(child);
    }
  }
  syncPath(path);
}

// In PGlite 0.5.8, NodeFS.syncToFs and the wasm fdatasync syscall are
// no-ops. Choose wal_sync_method=fsync and bridge the module's fd_sync hook
// to the host. A different binding must qualify its own durability path.
class SyncedNodeFS extends NodeFS {
  counts = { files: 0, directories: 0, wal: 0 };
  failure = null;

  async init(pg, opts) {
    const { emscriptenOpts } = await super.init(pg, opts);
    emscriptenOpts.preRun.push(({ FS }) => {
      const node = FS.filesystems.NODEFS;
      assert.equal(node.stream_ops.fsync, undefined, "review NodeFS fsync support");
      node.stream_ops.fsync = (stream) => {
        try {
          const path = node.realPath(stream.node);
          if (FS.isDir(stream.node.mode)) {
            syncPath(path);
            this.counts.directories++;
          } else {
            fsyncSync(stream.nfd);
            this.counts.files++;
            if (/\/pg_wal\/[0-9A-F]{24}$/.test(path)) this.counts.wal++;
          }
          return 0;
        } catch (err) {
          this.failure ??= err;
          throw err;
        }
      };
    });
    return { emscriptenOpts };
  }
}

// Use deterministic, incompressible values on both sides of page and
// chunk boundaries. Check the bytes independently of the database.
function payload(label, length) {
  return createHash("shake256", { outputLength: length }).update(label).digest();
}
const base = [
  [1, "first", 8191],
  [2, "middle", 8193],
  [3, "last", 65537],
];
const accepted = [4, "committed", 131073];
const forked = [5, "fork-only", 65535];
const seeded = [...base, accepted];
const mutated = [[1, "changed", 8192], base[2], accepted, forked];

async function insert(db, [id, label, length]) {
  await db.query("INSERT INTO items VALUES ($1,$2,$3)", [id, label, payload(label, length)]);
}

async function verify(db, expected) {
  const { rows } = await db.query("SELECT id, label, data FROM items ORDER BY id");
  assert.equal(rows.length, expected.length);
  for (const [i, [id, label, size]] of expected.entries()) {
    assert.equal(rows[i].id, id);
    assert.equal(rows[i].label, label);
    assert(Buffer.from(rows[i].data).equals(payload(label, size)), "corrupt row " + id);
  }
  assert.deepEqual(
    (await db.query("SELECT * FROM verify_heapam('items', false, true)")).rows,
    [],
  );
  await db.query("SELECT bt_index_parent_check('items_pkey', true)");
  await db.query("SELECT bt_index_parent_check('items_label_key', true)");
}

async function bench(db, fs, transactions) {
  const times = [];
  const buffers = Array.from({ length: transactions }, (_, i) => payload(String(i), 4096));
  await db.exec("CREATE TABLE samples (id int PRIMARY KEY, data bytea NOT NULL)");
  const start = performance.now();
  for (const [i, bytes] of buffers.entries()) {
    const before = fs.counts.wal;
    const t = performance.now();
    const result = await db.query("INSERT INTO samples VALUES ($1,$2)", [i, bytes]);
    times.push(performance.now() - t);
    assert.equal(result.affectedRows, 1);
    assert(fs.counts.wal > before, "commit returned without a WAL fsync");
  }
  const seconds = (performance.now() - start) / 1000;
  times.sort((a, b) => a - b);
  return {
    transactions: times.length,
    payload_bytes: buffers[0].length,
    concurrency: 1,
    transactions_per_second: times.length / seconds,
    p50_ms: times[Math.ceil(0.5 * times.length) - 1],
    p95_ms: times[Math.ceil(0.95 * times.length) - 1],
    p99_ms: times[Math.ceil(0.99 * times.length) - 1],
  };
}

async function runStage(root, stage, transactions) {
  const path = join(root, "pgdata");
  if (stage === "uncommitted") {
    mkdirSync(path, { mode: 0o700 });
  } else {
    // PGlite otherwise initializes a new cluster when PG_VERSION is absent.
    assert(lstatSync(path).isDirectory());
    assert.equal(readFileSync(join(path, "PG_VERSION"), "utf8").trim(), "18");
    assert(lstatSync(join(path, "global", "pg_control")).size > 0);
  }
  const fs = new SyncedNodeFS(path);
  const db = await PGlite.create({
    fs,
    extensions: { amcheck },
    relaxedDurability: false,
    startParams: [
      ...PGlite.defaultStartParams.filter((param) => param !== "-F"),
      "-c", "fsync=on",
      "-c", "wal_sync_method=fsync",
      "-c", "synchronous_commit=on",
      "-c", "full_page_writes=on",
    ],
  });
  const { rows: [config] } = await db.query(`
    SELECT version() AS version, current_setting('fsync') AS fsync,
           current_setting('wal_sync_method') AS method,
           current_setting('synchronous_commit') AS synchronous,
           current_setting('full_page_writes') AS full_pages,
           current_setting('data_checksums') AS checksums`);
  assert.match(config.version, /\(PGlite 0\.5\.8\)/);
  assert.equal(config.method, "fsync");
  for (const key of ["fsync", "synchronous", "full_pages", "checksums"]) {
    assert.equal(config[key], "on", key);
  }
  const report = { stage, fsync: fs.counts };
  if (stage === "uncommitted") {
    await db.exec(`
      CREATE EXTENSION amcheck;
      CREATE TABLE items (id int PRIMARY KEY, label text UNIQUE NOT NULL, data bytea NOT NULL)`);
    await db.transaction(async (tx) => {
      for (const row of base) await insert(tx, row);
    });
    await db.transaction(async (tx) => {
      await tx.exec("DELETE FROM items");
      await tx.rollback();
    });
    await assert.rejects(insert(db, [7, "middle", 12]), { code: "23505" });
    await verify(db, base);
    await db.exec("CHECKPOINT");
    syncBootstrap(path);
    syncPath(root);
    await db.exec("BEGIN; DELETE FROM items WHERE id=1");
    await insert(db, [6, "uncommitted", 131073]);
    // Flush dirty heap pages while the transaction is still open.
    await db.exec("CHECKPOINT");
    assert.deepEqual((await db.query("SELECT id FROM items ORDER BY id")).rows,
      [{ id: 2 }, { id: 3 }, { id: 6 }]);
  } else if (stage === "committed") {
    await verify(db, base);
    const before = fs.counts.wal;
    await insert(db, accepted);
    assert(fs.counts.wal > before, "missing WAL fsync at commit");
    // No checkpoint or close. Recovery must find the acknowledged insert.
  } else if (stage === "bench") {
    await verify(db, seeded);
    report.benchmark = await bench(db, fs, transactions);
  } else {
    await verify(db, stage === "verify-mutated" ? mutated : seeded);
    if (stage === "mutate") {
      await db.transaction(async (tx) => {
        await tx.query("UPDATE items SET label='changed', data=$1 WHERE id=1",
          [payload("changed", 8192)]);
        await tx.exec("DELETE FROM items WHERE id=2");
        await insert(tx, forked);
      });
      await verify(db, mutated);
    } else if (stage === "verify-bench") {
      const { rows } = await db.query("SELECT id, data FROM samples ORDER BY id");
      assert.equal(rows.length, transactions);
      for (const [i, row] of rows.entries()) {
        assert.equal(row.id, i);
        assert(Buffer.from(row.data).equals(payload(String(i), 4096)), "corrupt sample " + i);
      }
      await db.exec("DROP TABLE samples");
    }
    await db.exec("CHECKPOINT");
    await db.close();
    assert(!lstatSync(join(path, "postmaster.pid"), { throwIfNoEntry: false }),
      "database did not close cleanly");
  }
  if (fs.failure) throw fs.failure;
  assert(fs.counts.files > 0 && fs.counts.wal > 0, "no host WAL sync observed");
  return report;
}

// Keep the watchdog outside the WASM process so synchronous I/O and
// synchronous database startup are also covered by the deadline.
function supervise(root, stage, transactions, timeoutMs) {
  const crash = crashStages.has(stage);
  return new Promise((resolveStage, reject) => {
    const args = ["--worker", root, stage, String(transactions)];
    const child = fork(new URL(import.meta.url), args, {
      stdio: ["ignore", "ignore", "inherit", "ipc"],
    });
    let report;
    let expired = false;
    const timer = setTimeout(() => {
      expired = true;
      child.kill("SIGKILL");
    }, timeoutMs);
    child.once("message", (message) => {
      report = message;
      if (crash) child.kill("SIGKILL");
    });
    child.once("error", reject);
    child.once("close", (code, signal) => {
      clearTimeout(timer);
      const terminated = crash ? signal === "SIGKILL" : code === 0;
      if (expired || report?.stage !== stage || !terminated) {
        const reason = `timeout=${expired}, status=${code}, signal=${signal}`;
        reject(new Error(`${stage} failed (${reason})`));
      } else {
        resolveStage({ ...report, signal });
      }
    });
  });
}

async function main() {
  if (process.send && process.argv[2] === "--worker") {
    const [root, stage, transactions] = process.argv.slice(3);
    process.once("disconnect", () => process.exit(1));
    const report = await runStage(root, stage, Number(transactions));
    process.send(report, () => {
      if (!crashStages.has(stage)) process.exit(0);
    });
    return;
  }
  const { values } = parseArgs({
    options: {
      root: { type: "string" },
      phase: { type: "string" },
      transactions: { type: "string", default: "32" },
    },
  });
  assert(values.root && stages.has(values.phase),
    "expected --root DIR --phase seed|verify|mutate|verify-mutated|bench");
  const root = resolve(values.root);
  const count = Number(values.transactions);
  assert(Number.isInteger(count) && count >= 1 && count <= 1024,
    "--transactions must be between 1 and 1024");
  const timeout = Number(process.env.PGLITE_BRANCH_TIMEOUT_MS ?? 1_200_000);
  assert(Number.isInteger(timeout) && timeout > 0 && timeout <= 3_600_000);
  if (values.phase === "seed") {
    if (!lstatSync(root, { throwIfNoEntry: false })) mkdirSync(root, { mode: 0o700 });
    assert.deepEqual(readdirSync(root), [], "seed requires a fresh private directory");
  }
  assert(lstatSync(root).isDirectory());
  const lock = join(root, ".pglite-test-running");
  const fixture = join(root, ".mount-rs-pglite");
  mkdirSync(lock, { mode: 0o700 });
  const results = [];
  let failure;
  try {
    // Starting PostgreSQL can write to PGDATA even for a verification query.
    // Only open a data directory explicitly initialized by this fixture.
    if (values.phase === "seed") {
      writeFileSync(fixture, marker, { flag: "wx", mode: 0o600 });
      syncPath(fixture);
    } else {
      assert(lstatSync(fixture).isFile());
      assert.equal(readFileSync(fixture, "utf8"), marker);
    }
    for (const stage of stages.get(values.phase)) {
      results.push(await supervise(root, stage, count, timeout));
    }
  } catch (err) {
    failure = err;
  }
  try {
    rmdirSync(lock);
  } catch (cleanup) {
    if (failure) {
      throw new AggregateError([failure, cleanup], "PGlite workload and lock removal failed");
    }
    throw cleanup;
  }
  if (failure) throw failure;
  const { benchmark, ...first } = results[0];
  results[0] = first;
  console.log(JSON.stringify({
    engine: "pglite", version: "0.5.8", phase: values.phase, results, ...benchmark,
  }));
}

main().catch((error) => {
  console.error(error);
  process.exit(1);
});
