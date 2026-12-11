"""Run local recovery and show observed values across checkpoint publication."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier

from recovery_images import HALF_PAGE, REORDERED
from stonepage import Compaction, CorruptStore, Snapshot, Store


def run_interleaving(store: Store, rounds: int) -> tuple[Compaction, tuple[Snapshot, ...]]:
    barrier = Barrier(2, timeout=15)
    with store.stage_checkpoint() as checkpoint:
        base_revision = checkpoint.revision

        def write_batches() -> None:
            for revision in range(base_revision + 1, base_revision + rounds + 1):
                marker = str(revision).encode("ascii")
                barrier.wait()
                store.commit({b"left": marker, b"right": marker})
                barrier.wait()

        def read_snapshots() -> tuple[Snapshot, ...]:
            samples = []
            for _ in range(rounds):
                barrier.wait()
                samples.append(store.snapshot())
                barrier.wait()
            return tuple(samples)

        with ThreadPoolExecutor(max_workers=2) as workers:
            writer = workers.submit(write_batches)
            reader = workers.submit(read_snapshots)
            writer.result(timeout=30)
            samples = reader.result(timeout=30)
        return checkpoint.publish(), samples


def _view(snapshot: Snapshot) -> dict:
    return {
        "revision": snapshot.revision,
        "values": {key.decode("ascii"): value.decode("ascii") for key, value in snapshot.items()},
    }


def _emit(event: str, **fields) -> None:
    print(json.dumps({"event": event, **fields}, sort_keys=True), flush=True)


def main() -> None:
    with TemporaryDirectory(prefix="stonepage-demo-") as temporary:
        root = Path(temporary)
        partial = root / "partial"
        partial.mkdir()
        journal = partial / "store.pages"
        journal.write_bytes(HALF_PAGE)
        image_size = journal.stat().st_size
        with Store(partial) as store:
            recovered = store.snapshot()
            _emit(
                "tail_recovered", image_bytes=image_size, repaired_bytes=journal.stat().st_size,
                discarded_tail_bytes=store.discarded_tail_bytes, **_view(recovered),
            )
            for revision in range(recovered.revision + 1, recovered.revision + 9):
                marker = str(revision).encode("ascii")
                store.commit({b"left": marker, b"right": marker})
            report, samples = run_interleaving(store, rounds=12)
            _emit("checkpoint_published", **asdict(report), snapshots=[_view(item) for item in samples])
        with Store(partial) as reopened:
            _emit("reopened", discarded_tail_bytes=reopened.discarded_tail_bytes, **_view(reopened.snapshot()))

        reordered = root / "reordered"
        reordered.mkdir()
        journal = reordered / "store.pages"
        journal.write_bytes(REORDERED)
        try:
            with Store(reordered):
                raise RuntimeError("out-of-order image opened successfully")
        except CorruptStore as error:
            _emit("replay_rejected", reason=str(error), image_bytes=journal.stat().st_size)


if __name__ == "__main__":
    main()
