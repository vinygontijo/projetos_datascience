"""Compare the window query with a slow, direct replay of each observed prefix."""

import random
import unittest
from contextlib import closing
from operator import itemgetter

from store import connect, ingest, snapshot


def expected(events):
    # Replay source writes in their own order. A delete removes the key entirely.
    auths, points = {}, {}
    writes = (e for e in events if e["source"] == "sqlserver")
    for row in sorted(writes, key=itemgetter("lsn", "seq")):
        key = row["authorization_id"]
        if row["op"] == "delete":
            auths.pop(key, None)
        else:
            auths[key] = row

    limits = (e for e in events if e["source"] == "mongodb")
    for row in sorted(limits, key=itemgetter("revision")):
        key = row["account_id"], row["effective_at"]
        if row["limit_cents"] is None:
            points.pop(key, None)
        else:
            points[key] = row

    result = []
    for key, auth in sorted(auths.items()):
        candidates = (p for (account, start), p in points.items()
                      if account == auth["account_id"] and start <= auth["decided_at"])
        latest = max(candidates, key=itemgetter("effective_at"), default={})
        limit = latest.get("limit_cents")
        verdict = "NO_LIMIT"
        if limit is not None:
            verdict = "WITHIN_LIMIT" if auth["amount_cents"] <= limit else "OVER_LIMIT"
        result.append({
            **{k: v for k, v in auth.items() if k not in ("source", "op")},
            **{k: latest.get(k) for k in ("event_id", "revision", "effective_at", "limit_cents")},
            "verdict": verdict,
        })
    return result


def deliveries(seed):
    rng = random.Random(seed)
    events = []
    for i in range(48):
        for lsn, seq in [(15, 1), (16, 1), (16, 2)]:
            deleted = seq == 2 and i % 4 == 0
            events.append(dict(
                source="sqlserver", authorization_id=f"A{i}", account_id=f"C{i % 5}",
                lsn=f"{lsn:020x}", seq=f"{seq:020x}", op="delete" if deleted else "upsert",
                decided_at=f"2026-02-02T{rng.randrange(8, 18):02}:00:00Z",
                amount_cents=rng.choice([0, 1, 500, 501, 1000]),
            ))
    # Account C4 has no limits. For the rest, a revision can erase a boundary.
    for i in range(4):
        for hour in (9, 11, 13, 15):
            for rev in (1, 2, 3):
                events.append(dict(
                    source="mongodb", account_id=f"C{i}", event_id=f"M{i}-{hour}-{rev}",
                    effective_at=f"2026-02-02T{hour:02}:00:00Z", revision=rev,
                    limit_cents=rng.choice([None, 0, 500, 1000]),
                ))
    events.extend(rng.sample(events, 8))
    rng.shuffle(events)
    return events


class HistoricalReplay(unittest.TestCase):
    def test_every_cut_after_all_batches_have_landed(self):
        for seed in (3, 17, 81, 109):
            events = deliveries(seed)
            with closing(connect()) as db:
                cuts = {}
                for i in range(0, len(events), 20):
                    name = f"batch-{i // 20}"
                    ingest(db, name, events[i:i + 20])
                    cuts[name] = expected(events[:i + 20])
                for name, rows in cuts.items():
                    with self.subTest(seed=seed, cutoff=name):
                        self.assertEqual(snapshot(db, name), rows)


if __name__ == "__main__":
    unittest.main()
