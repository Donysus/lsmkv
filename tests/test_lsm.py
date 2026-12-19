import os, random, signal, subprocess, sys, textwrap, time
import hypothesis.strategies as st
from hypothesis import settings
from hypothesis.stateful import RuleBasedStateMachine, rule, invariant, initialize
from lsmkv import DB
from lsmkv.bloom import BloomFilter
from lsmkv.wal import WAL, PUT, encode


def test_put_get_delete_and_overwrite(tmp_path):
    db = DB(str(tmp_path), memtable_bytes=64)
    db.put(b"a", b"1"); db.put(b"b", b"2"); db.put(b"a", b"3"); db.delete(b"b")
    assert db.get(b"a") == b"3" and db.get(b"b") is None and db.get(b"zz") is None


def test_tombstone_shadows_older_table(tmp_path):
    db = DB(str(tmp_path), compaction_trigger=99)
    db.put(b"k", b"old"); db.flush()
    db.delete(b"k"); db.flush()
    assert len(db.tables) == 2 and db.get(b"k") is None
    db.compact()
    assert db.get(b"k") is None and len(db.tables) == 1 and db.tables[0].count == 0


def test_scan_is_sorted_and_merges_all_levels(tmp_path):
    db = DB(str(tmp_path), compaction_trigger=99)
    for i in range(0, 100, 2):
        db.put(b"%03d" % i, b"t1")
    db.flush()
    for i in range(1, 100, 2):
        db.put(b"%03d" % i, b"mem")
    db.put(b"010", b"new")
    got = db.scan(b"005", b"015")
    assert [k for k, _ in got] == [b"%03d" % i for i in range(5, 15)]
    assert dict(got)[b"010"] == b"new"


def test_reopen_recovers_from_wal_and_tables(tmp_path):
    db = DB(str(tmp_path), memtable_bytes=200)
    for i in range(100):
        db.put(b"k%d" % i, b"v%d" % i)
    db.close()
    db2 = DB(str(tmp_path))
    assert all(db2.get(b"k%d" % i) == b"v%d" % i for i in range(100))


def test_torn_wal_tail_is_truncated(tmp_path):
    p = tmp_path / "wal.log"
    p.write_bytes(encode(PUT, b"a", b"1") + encode(PUT, b"b", b"2")[:-3])
    assert [(k, v) for _, k, v in WAL.replay(str(p))] == [(b"a", b"1")]
    assert p.stat().st_size == len(encode(PUT, b"a", b"1"))


def test_bloom_false_positive_rate_near_theory():
    bf = BloomFilter.for_capacity(10_000, 10)
    for i in range(10_000):
        bf.add(b"in%d" % i)
    assert all(bf.might_contain(b"in%d" % i) for i in range(10_000))      # no false negatives
    fpr = sum(bf.might_contain(b"out%d" % i) for i in range(100_000)) / 100_000
    assert fpr < 2 * BloomFilter.theoretical_fpr(10, bf.k)


class Model(RuleBasedStateMachine):
    """Random sequences of put, delete, flush, compact and reopen must match a plain dict."""
    keys = st.binary(min_size=1, max_size=4)

    @initialize()
    def setup(self):
        import tempfile
        self.dir = tempfile.mkdtemp()
        self.db = DB(self.dir, memtable_bytes=128, compaction_trigger=3)
        self.model = {}

    @rule(k=keys, v=st.binary(max_size=8))
    def put(self, k, v):
        self.db.put(k, v); self.model[k] = v

    @rule(k=keys)
    def delete(self, k):
        self.db.delete(k); self.model.pop(k, None)

    @rule()
    def flush(self):
        self.db.flush()

    @rule()
    def compact(self):
        self.db.compact()

    @rule()
    def reopen(self):
        self.db.close(); self.db = DB(self.dir, memtable_bytes=128, compaction_trigger=3)

    @rule(k=keys)
    def get(self, k):
        assert self.db.get(k) == self.model.get(k)

    @invariant()
    def scan_matches(self):
        if hasattr(self, "db"):
            assert self.db.scan() == sorted(self.model.items())

    def teardown(self):
        if hasattr(self, "db"):
            self.db.close()


TestModel = Model.TestCase
TestModel.settings = settings(max_examples=300, stateful_step_count=60, deadline=None)


CHILD = textwrap.dedent("""
    import sys
    from lsmkv import DB
    db = DB(sys.argv[1], memtable_bytes=4096, compaction_trigger=3)
    i = 0
    while True:
        db.put(b"key%08d" % i, b"val%08d" % i)
        print(i, flush=True)        # acknowledged only after the fsynced write returns
        i += 1
""")


def test_sigkill_never_loses_an_acknowledged_write(tmp_path):
    rng = random.Random(7)
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    for trial in range(20):
        d = tmp_path / f"t{trial}"
        p = subprocess.Popen([sys.executable, "-c", CHILD, str(d)], stdout=subprocess.PIPE, text=True,
                             cwd=root, env={**os.environ, "PYTHONPATH": root})
        time.sleep(rng.uniform(0.2, 1.0))
        p.send_signal(signal.SIGKILL)
        acked = [int(x) for x in p.stdout.read().split()]
        p.wait()
        db = DB(str(d))
        last = acked[-1] if acked else -1
        assert all(db.get(b"key%08d" % i) == b"val%08d" % i for i in range(last + 1))
        db.close()
