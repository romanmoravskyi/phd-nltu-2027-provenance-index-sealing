"""Delete-by-query on a shared index vs deleting a per-episode index (OpenSearch 2.15.0, single node).
Usage: python delete_vs_drop.py [readings_per_doc] > raw.jsonl
The published run used 30 readings per document. See README.md in this folder for the OpenSearch container."""
import json, random, sys, time, requests

OS = "http://127.0.0.1:9221"
EPISODES = {2: 3000, 4: 6000, 6: 4500}   # episodeSeq -> detailed docs, as in the episode-seal runs
VICTIM = 2
NREAD = int(sys.argv[1]) if len(sys.argv) > 1 else 20
S = requests.Session()
SETTINGS = {"number_of_shards": 1, "number_of_replicas": 0, "refresh_interval": "1s",
            "store.stats_refresh_interval": "0ms"}  # store.size read fresh, not from the 10 s stats cache
MAPPINGS = {"dynamic": True, "properties": {
    "alertId": {"type": "keyword"}, "sensorId": {"type": "keyword"},
    "timestamp": {"type": "date", "format": "epoch_millis"},
    "windowStart": {"type": "date", "format": "epoch_millis"},
    "windowEnd": {"type": "date", "format": "epoch_millis"},
    "provenanceLevel": {"type": "keyword"}, "sharedSubgraphRef": {"type": "keyword"},
    "parentRefs": {"type": "long"}, "tupleCount": {"type": "integer"}, "kind": {"type": "keyword"},
    "depth": {"type": "integer"}, "fanIn": {"type": "integer"}, "episodeSeq": {"type": "integer"},
    "provenance": {"type": "object", "properties": {"readings": {"type": "object", "properties": {
        "value": {"type": "double"}, "uid": {"type": "long"},
        "timestamp": {"type": "date", "format": "epoch_millis"}}}}}}}


def doc(ep, i, rnd):
    t0 = 1795622000000 + ep * 100000 + i * 20
    return {"alertId": f"a-{ep}-{i}", "sensorId": f"sensor-{rnd.randrange(5000)}", "timestamp": t0,
            "windowStart": t0 - 1000, "windowEnd": t0, "provenanceLevel": "DETAILED",
            "parentRefs": [rnd.getrandbits(40) for _ in range(3)], "tupleCount": NREAD, "kind": "ANOMALY",
            "depth": 1, "fanIn": NREAD, "episodeSeq": ep, "sharedSubgraphRef": "%064x" % rnd.getrandbits(256),
            "provenance": {"readings": [{"uid": rnd.getrandbits(40), "timestamp": t0 - rnd.randrange(1000),
                                         "value": round(rnd.uniform(-50, 150), 3)} for _ in range(NREAD)]}}


def ok(r):
    if r.status_code >= 300:
        raise SystemExit(f"{r.status_code} {r.text[:500]}")
    return r.json()


def create(index):
    ok(S.put(f"{OS}/{index}", json={"settings": SETTINGS, "mappings": MAPPINGS}))


def load(index, ep, rnd):
    n = EPISODES[ep]
    for start in range(0, n, 1000):
        lines = []
        for i in range(start, min(n, start + 1000)):
            lines.append(json.dumps({"index": {"_index": index, "_id": f"run-{ep}-{i}"}}))
            lines.append(json.dumps(doc(ep, i, rnd)))
        res = ok(S.post(f"{OS}/_bulk", data="\n".join(lines) + "\n",
                        headers={"Content-Type": "application/x-ndjson"}))
        if res["errors"]:
            raise SystemExit("bulk errors")


def settle(pattern):
    """Refresh + flush, then wait until no merge runs and size is stable on two reads 2 s apart."""
    ok(S.post(f"{OS}/{pattern}/_refresh")); ok(S.post(f"{OS}/{pattern}/_flush"))
    prev = None
    for _ in range(120):
        st = ok(S.get(f"{OS}/{pattern}/_stats/merge,store,docs"))["_all"]["primaries"]
        cur = (st["store"]["size_in_bytes"], st["docs"]["count"], st["docs"]["deleted"])
        if st["merges"]["current"] == 0 and cur == prev:
            return
        prev = cur
        time.sleep(2)
    raise SystemExit("did not settle")


def snap(pattern):
    rows = ok(S.get(f"{OS}/_cat/indices/{pattern}?format=json&bytes=b&h=index,docs.count,docs.deleted,store.size"))
    segs = ok(S.get(f"{OS}/_cat/segments/{pattern}?format=json"))
    tot = {"docs.count": sum(int(r["docs.count"]) for r in rows),
           "docs.deleted": sum(int(r["docs.deleted"]) for r in rows),
           "store.size": sum(int(r["store.size"]) for r in rows), "segments": len(segs)}
    return {"indices": sorted(rows, key=lambda r: r["index"]), "total": tot}


def timed(method, url, **kw):
    t = time.perf_counter(); body = ok(S.request(method, url, **kw)); return round((time.perf_counter() - t) * 1000, 1), body


def shared(rep):
    ok(S.delete(f"{OS}/dvd-*")); idx = "dvd-shared"; create(idx); rnd = random.Random(rep)
    for ep in EPISODES:
        load(idx, ep, rnd)
    settle(idx); before = snap(idx)
    ms, body = timed("POST", f"{OS}/{idx}/_delete_by_query?refresh=true&wait_for_completion=true&conflicts=proceed",
                     json={"query": {"term": {"episodeSeq": VICTIM}}})
    settle(idx); after = snap(idx)
    # The merge can drop soft-deleted docs only once the peer-recovery retention lease has moved past the
    # deletes (renewed in the background); before that only_expunge_deletes is a no-op.
    seq = ok(S.get(f"{OS}/{idx}/_stats?level=shards"))["indices"][idx]["shards"]["0"][0]["seq_no"]["max_seq_no"]
    t = time.perf_counter()
    while ok(S.get(f"{OS}/{idx}/_stats?level=shards"))["indices"][idx]["shards"]["0"][0][
            "retention_leases"]["leases"][0]["retaining_seq_no"] <= seq:
        time.sleep(0.5)
    lease_wait_s = round(time.perf_counter() - t, 1)
    mms, mbody = timed("POST", f"{OS}/{idx}/_forcemerge?only_expunge_deletes=true")
    settle(idx); merged = snap(idx)
    return {"case": "shared", "rep": rep, "dbq_ms": ms, "dbq_deleted": body["deleted"], "dbq_took_ms": body["took"],
            "dbq_failures": body["failures"], "lease_wait_s": lease_wait_s, "merge_ms": mms, "merge_shards": mbody["_shards"],
            "before": before, "after_delete": after, "after_merge": merged}


def per_episode(rep):
    ok(S.delete(f"{OS}/dvd-*")); rnd = random.Random(rep)
    for ep in EPISODES:
        create(f"dvd-ep-{ep}"); load(f"dvd-ep-{ep}", ep, rnd)
    settle("dvd-ep-*"); before = snap("dvd-ep-*")
    ms, body = timed("DELETE", f"{OS}/dvd-ep-{VICTIM}")
    settle("dvd-ep-*"); after = snap("dvd-ep-*")
    return {"case": "per-episode", "rep": rep, "delete_ms": ms, "ack": body.get("acknowledged"),
            "before": before, "after_delete": after}


if __name__ == "__main__":
    info = ok(S.get(OS))
    print(json.dumps({"opensearch": info["version"]["number"], "readings_per_doc": NREAD, "episodes": EPISODES,
                      "victim_episode": VICTIM, "started_utc": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())}), flush=True)
    for rep in (1, 2, 3):
        print(json.dumps(shared(rep)), flush=True)
        print(json.dumps(per_episode(rep)), flush=True)
    ok(S.delete(f"{OS}/dvd-*"))
