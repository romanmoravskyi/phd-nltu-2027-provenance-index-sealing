# Delete by query against deleting a whole index

This small experiment removes one episode of detailed provenance documents from OpenSearch in two ways:

- **Shared index:** all three episodes are in one index. The script calls `_delete_by_query` for one episode and
  then `_forcemerge?only_expunge_deletes=true`.
- **Index per episode:** each episode has its own index. The script deletes the index of that episode.

It needs no Flink job. One Python script loads synthetic documents into one OpenSearch node and measures the call
times and the index sizes. Each case runs three times. The whole run takes about two minutes.

## 1. Start one OpenSearch node

```bash
docker run -d --name idxseal-delete-vs-drop -p 127.0.0.1:9221:9200 -e discovery.type=single-node -e DISABLE_SECURITY_PLUGIN=true -e DISABLE_INSTALL_DEMO_CONFIG=true -e "OPENSEARCH_JAVA_OPTS=-Xms512m -Xmx512m" opensearchproject/opensearch:2.15.0
```

The security plugin is off, so the port is open only on this machine. Wait until `curl http://127.0.0.1:9221`
answers.

The script sets the index settings itself: 1 shard, 0 replicas, a refresh interval of 1 s, and
`store.stats_refresh_interval` of 0 ms, so that every size is read fresh.

## 2. Run the script

It needs Python 3 and the package `requests` (`pip install requests`). From the root of the repository:

```bash
mkdir -p results/delete-vs-drop
python experiments/delete-vs-drop/delete_vs_drop.py 30 > results/delete-vs-drop/raw.jsonl
```

`30` is the number of sensor readings in one document, as in the published run. With 30 readings, 3 000 documents
take about as much space as the first detailed episode of the Flink runs. Without the argument the script uses 20.

In Windows PowerShell 5.1 the sign `>` writes UTF-16. Use
`cmd /c "python experiments/delete-vs-drop/delete_vs_drop.py 30 > results/delete-vs-drop/raw.jsonl"` there.

The script deletes every index named `dvd-*` on `127.0.0.1:9221` before each case and at the end.

## 3. What raw.jsonl holds

Line 1 is the header: OpenSearch version, readings per document, documents per episode, the deleted episode and the
start time. Then comes one line per case and repetition, in the order shared, per-episode, shared, and so on.

| Field | Meaning |
|---|---|
| `case`, `rep` | `shared` or `per-episode`, and the repetition (1 to 3) |
| `before`, `after_delete`, `after_merge` | per index and in total: `docs.count`, `docs.deleted`, `store.size` in bytes; in total also the number of segments |
| `dbq_ms`, `dbq_took_ms` | time of the `_delete_by_query` call seen by the client, and as the server reports it |
| `dbq_deleted`, `dbq_failures` | documents deleted by the query, and its failures |
| `lease_wait_s` | wait before the merge, until the shard may drop the deleted documents (its retention lease has passed them) |
| `merge_ms`, `merge_shards` | time and shard result of the `_forcemerge` call |
| `delete_ms`, `ack` | time of the index delete, and whether OpenSearch acknowledged it |

`after_merge` and the `dbq_*`, `lease_wait_s` and `merge_*` fields exist only for `shared`; `delete_ms` and `ack`
only for `per-episode`. The sizes are read after a refresh and a flush, once no merge runs and the size stays the same.

The published data are in `data/delete-vs-drop/`.

## 4. Remove the container

```bash
docker rm -f -v idxseal-delete-vs-drop
```
