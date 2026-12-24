// Run the actual script against a small in-memory substitute for the shell.
const assert = require("node:assert/strict");
const { readFileSync } = require("node:fs");
const { runInNewContext } = require("node:vm");
const script = readFileSync(__dirname + "/limits.js", "utf8");
const doc = { _id: "M1", account_id: "C1", effective_at: new Date("2026-02-02T09:00:00Z"),
  revision: 1, limit_cents: 100000 };
const insert = { _id: { _data: "t1" }, operationType: "insert", fullDocument: doc };
let candidate;
function replay(...events) {
  const rows = [];
  candidate = null;
  const take = () => events.shift() ?? null;
  const db = { limitRevisions: { watch: (_, options) => {
    assert.equal(options.resumeAfter._data, "t0");
    return { next: take, tryNext: take, close() {} };
  } } };
  runInNewContext(script, { db, process: { env: { RESUME_AFTER: '{"_data":"t0"}' } },
    EJSON: JSON, print: line => rows.push(JSON.parse(line)),
    require: () => ({ writeSync: (_, value) => { candidate = value; } }) });
  return rows;
}

const retract = { ...insert, _id: { _data: "t2" },
  fullDocument: { ...doc, _id: "M2", revision: 2, limit_cents: null } };
const rows = replay(insert, retract);
assert.deepEqual(rows[0], { source: "mongodb", event_id: "M1", account_id: "C1",
  effective_at: "2026-02-02T09:00:00Z", revision: 1, limit_cents: 100000 });
assert.equal(rows[1].limit_cents, null);
assert.equal(candidate, 'RESUME_AFTER={"_data":"t2"}\n');
assert.throws(() => replay(insert, { operationType: "update" }), /immutable/);
assert.equal(candidate, null);
for (const limit_cents of [-1, 1.5, 2 ** 53, "500", undefined]) {
  assert.throws(() => replay({ ...insert, fullDocument: { ...doc, limit_cents } }), /integer/);
}
assert.equal(replay(...Array(501).fill(insert)).length, 500);
