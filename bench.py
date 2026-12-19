"""Benchmarks: python bench.py. 100,000 keys of 16 bytes, values of 100 bytes."""
import os, random, shutil, tempfile, time, json
from lsmkv import DB
from lsmkv.bloom import BloomFilter

N, rng = 100_000, random.Random(0)
keys = [b"user%012d" % i for i in range(N)]; rng.shuffle(keys)
val = os.urandom(100); out = {}

def run(sync, n, bpk=10, trigger=4):
    d = tempfile.mkdtemp(); db = DB(d, memtable_bytes=1 << 20, compaction_trigger=trigger, sync=sync, bits_per_key=bpk)
    t = time.perf_counter()
    for k in keys[:n]: db.put(k, val)
    w = n / (time.perf_counter() - t); return d, db, w

d, db, out["writes_per_s_fsync_each"] = run("always", 5_000); db.close(); shutil.rmtree(d)
for bpk, tag in [(10, "bloom10"), (0, "no_bloom")]:
    d, db, w = run("none", N, bpk, trigger=99)            # no compaction: many tables, worst case reads
    out[f"writes_per_s_{tag}"] = w; out["tables_uncompacted"] = len(db.tables)
    sample = rng.sample(keys, 10_000)
    t = time.perf_counter(); assert all(db.get(k) == val for k in sample); out[f"hit_reads_per_s_{tag}"] = 10_000 / (time.perf_counter() - t)
    db.stats.update(table_probes=0, bloom_skips=0)
    miss = [b"miss%012d" % i for i in range(10_000)]
    t = time.perf_counter(); assert all(db.get(k) is None for k in miss); out[f"miss_reads_per_s_{tag}"] = 10_000 / (time.perf_counter() - t)
    out[f"tables_probed_per_miss_{tag}"] = db.stats["table_probes"] / 10_000
    db.close(); shutil.rmtree(d)
d, db, _ = run("none", N); db.compact()
sample = rng.sample(keys, 10_000); t = time.perf_counter(); assert all(db.get(k) == val for k in sample)
out["hit_reads_per_s_after_compaction"] = 10_000 / (time.perf_counter() - t); db.close(); shutil.rmtree(d)
bf = BloomFilter.for_capacity(N, 10); [bf.add(k) for k in keys]
out["bloom_fpr_measured"] = sum(bf.might_contain(b"absent%d" % i) for i in range(200_000)) / 200_000
out["bloom_fpr_theory"] = BloomFilter.theoretical_fpr(10, bf.k)
print(json.dumps({k: round(v, 4) if isinstance(v, float) else v for k, v in out.items()}, indent=1))
json.dump(out, open("bench_results.json", "w"), indent=1)
