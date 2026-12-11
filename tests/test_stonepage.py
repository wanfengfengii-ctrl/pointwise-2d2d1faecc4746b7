import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from demo import run_interleaving
from pageformat import PAGE_SIZE
from recovery_images import HALF_PAGE, REORDERED
from stonepage import CorruptStore, StaleCheckpoint, Store


class StoreTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory(prefix="stonepage-regression-")
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.journal = self.directory / "store.pages"

    def test_exact_batch_capacity_and_validation_leave_durable_state(self):
        with Store(self.directory) as store:
            self.assertEqual(store.snapshot().revision, 0)
            self.assertEqual(store.snapshot().items(), ())
            self.assertEqual(self.journal.stat().st_size, 2 * PAGE_SIZE)
            valid = {b"a": b"x" * 2048, b"b": b"y" * 2017}
            self.assertEqual(store.commit(valid), 1)
            self.assertEqual(self.journal.stat().st_size, 3 * PAGE_SIZE)
            committed_image = self.journal.read_bytes()
            rejected = (
                {b"a": b"x" * 2048, b"b": b"y" * 2018},
                {},
                {b"": b"bad key"},
                {b"k" * 256: b"bad key"},
                {b"key": b"v" * 2049},
            )
            for batch in rejected:
                with self.subTest(keys=[len(key) for key in batch]):
                    with self.assertRaises(ValueError):
                        store.commit(batch)
                    self.assertEqual(store.snapshot().revision, 1)
            self.assertEqual(self.journal.read_bytes(), committed_image)
        with Store(self.directory) as store:
            self.assertEqual(store.snapshot().revision, 1)
            self.assertEqual(dict(store.snapshot().items()), valid)

    def test_multipage_checkpoint_and_later_batches_round_trip(self):
        records = {bytes([0, index]): bytes([index]) * 1700 for index in range(18)}
        with Store(self.directory) as store:
            for key, value in records.items():
                store.commit({key: value})
            pinned = store.snapshot()
            report = store.compact()
            self.assertEqual((report.base_revision, report.published_revision, report.copied_batches), (18, 18, 0))
            self.assertEqual(report.bytes_before, 20 * PAGE_SIZE)
            self.assertEqual(report.bytes_after, 11 * PAGE_SIZE)
            self.assertEqual(self.journal.stat().st_size, report.bytes_after)
            self.assertEqual(store.commit({b"\0\0": None, b"\xff": b""}), 19)
        self.assertEqual(dict(pinned.items()), records)
        with Store(self.directory) as reopened:
            live = reopened.snapshot()
            self.assertEqual(live.revision, 19)
            self.assertIsNone(live.get(b"\0\0"))
            self.assertEqual(live.get(b"\xff"), b"")
            expected = records.copy()
            del expected[b"\0\0"]
            expected[b"\xff"] = b""
            self.assertEqual(live.items(), tuple(sorted(expected.items())))

    def test_short_tail_discards_whole_batch_and_allows_durable_reuse(self):
        self.journal.write_bytes(HALF_PAGE)
        with Store(self.directory) as store:
            self.assertEqual(store.discarded_tail_bytes, PAGE_SIZE // 2)
            snapshot = store.snapshot()
            self.assertEqual(snapshot.revision, 1)
            self.assertEqual(snapshot.items(), ((b"left", b"1"), (b"right", b"1")))
            self.assertEqual(self.journal.read_bytes(), HALF_PAGE[:3 * PAGE_SIZE])
            self.assertEqual(store.commit({b"left": None, b"right": b"2", b"queued": b"ok"}), 2)
        with Store(self.directory) as store:
            self.assertEqual(store.discarded_tail_bytes, 0)
            self.assertEqual(store.snapshot().revision, 2)
            self.assertEqual(store.snapshot().items(), ((b"queued", b"ok"), (b"right", b"2")))

    def test_reordered_pages_are_rejected_without_rewriting_them(self):
        self.journal.write_bytes(REORDERED)
        for _ in range(2):
            with self.assertRaisesRegex(CorruptStore, r"expected batch revision 2.*revision 3"):
                with Store(self.directory):
                    self.fail("opened an out-of-order journal")
            self.assertEqual(self.journal.read_bytes(), REORDERED)

    def test_snapshot_pairs_across_live_commits_and_checkpoint_publication(self):
        rounds = 24
        with Store(self.directory) as store:
            for revision in range(1, 11):
                marker = str(revision).encode("ascii")
                store.commit({b"left": marker, b"right": marker})
            pinned = store.snapshot()
            report, samples = run_interleaving(store, rounds)
            self.assertEqual(len(samples), rounds)
            for offset, snapshot in enumerate(samples):
                self.assertIn(snapshot.revision, (pinned.revision + offset, pinned.revision + offset + 1))
                marker = str(snapshot.revision).encode("ascii")
                self.assertEqual(snapshot.items(), ((b"left", marker), (b"right", marker)))
            self.assertEqual(report.base_revision, pinned.revision)
            self.assertEqual(report.published_revision, pinned.revision + rounds)
            self.assertEqual(report.copied_batches, rounds)
            self.assertLess(report.bytes_after, report.bytes_before)
            self.assertEqual(self.journal.stat().st_size, report.bytes_after)
            self.assertEqual(store.snapshot().items(), ((b"left", b"34"), (b"right", b"34")))
            self.assertEqual(store.commit({b"left": b"35", b"right": b"35"}), 35)
        self.assertEqual(pinned.items(), ((b"left", b"10"), (b"right", b"10")))
        with Store(self.directory) as reopened:
            self.assertEqual(reopened.snapshot().revision, 35)
            self.assertEqual(reopened.snapshot().items(), ((b"left", b"35"), (b"right", b"35")))

    def test_stale_and_abandoned_checkpoints_cannot_replace_the_active_image(self):
        with Store(self.directory) as store:
            store.commit({b"key": b"old"})
            with store.stage_checkpoint() as older:
                with store.stage_checkpoint() as newer:
                    store.commit({b"key": b"latest"})
                    self.assertEqual(newer.publish().copied_batches, 1)
                published_image = self.journal.read_bytes()
                with self.assertRaises(StaleCheckpoint):
                    older.publish()
            with store.stage_checkpoint() as abandoned:
                self.assertEqual(abandoned.revision, 2)
            with self.assertRaisesRegex(RuntimeError, "closed or already used"):
                abandoned.publish()
            self.assertEqual(self.journal.read_bytes(), published_image)
        with Store(self.directory) as reopened:
            self.assertEqual(reopened.snapshot().revision, 2)
            self.assertEqual(reopened.snapshot().get(b"key"), b"latest")

    def test_directory_ownership_is_exclusive_across_processes(self):
        probe = (
            "import sys\n"
            "from stonepage import Store, StoreBusy\n"
            "try:\n"
            "    with Store(sys.argv[1]) as store:\n"
            "        print(store.snapshot().get(b'key').decode('ascii'))\n"
            "except StoreBusy:\n"
            "    sys.exit(23)\n"
        )
        command = [sys.executable, "-B", "-c", probe, str(self.directory)]
        with Store(self.directory) as store:
            store.commit({b"key": b"committed"})
            occupied = subprocess.run(command, capture_output=True, text=True, timeout=10)
            self.assertEqual(occupied.returncode, 23, occupied.stderr)
        released = subprocess.run(command, capture_output=True, text=True, timeout=10)
        self.assertEqual(released.returncode, 0, released.stderr)
        self.assertEqual(released.stdout.strip(), "committed")
