// Run in mongosh. Wait for one change, then drain up to 499 more.
function integer(value, minimum) {
  if (["Int32", "Long"].includes(value?._bsontype)) value = Number(value.toString());
  if (!Number.isSafeInteger(value) || value < minimum) throw Error("Invalid integer");
  return value;
}

function normalize(change) {
  if (change.operationType !== "insert") throw Error("Expected an immutable insert");
  const doc = change.fullDocument;
  const validId = x => typeof x === "string" && /^[a-zA-Z0-9_.:-]{1,120}$/.test(x);
  if (![doc._id, doc.account_id].every(validId)) {
    throw Error("Expected string IDs");
  }
  const when = doc.effective_at;
  if (when.getUTCMilliseconds() !== 0) throw Error("Expected whole seconds");
  return {
    source: "mongodb",
    event_id: doc._id,
    account_id: doc.account_id,
    effective_at: when.toISOString().replace(".000Z", "Z"),
    revision: integer(doc.revision, 1),
    limit_cents: doc.limit_cents === null ? null : integer(doc.limit_cents, 0)
  };
}

const checkpoint = process.env.RESUME_AFTER;
const options = checkpoint ? { resumeAfter: EJSON.parse(checkpoint, { relaxed: false }) } : {};
const stream = db.limitRevisions.watch([], options);
let token;
try {
  for (let i = 0; i < 500; i++) {
    const change = i === 0 ? stream.next() : stream.tryNext();
    if (!change) break;
    print(JSON.stringify(normalize(change)));
    token = change._id;
  }
} finally {
  stream.close();
}
// Emit a candidate checkpoint only after every record in the batch serialized.
if (token) {
  const candidate = EJSON.stringify(token, null, 0, { relaxed: false });
  require("fs").writeSync(2, "RESUME_AFTER=" + candidate + "\n");
}
