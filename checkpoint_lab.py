"""File-backed workloads for cold reads and interrupted checkpoint publication."""
import argparse
import hashlib
import inspect
import mmap
import os
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
from unittest.mock import patch

import demo
from pageformat import BATCH, BEGIN, PAGE_SIZE, ROWS, SEAL, encode_entry, encode_page
from read_meter import count_reads
from stonepage import CorruptStore, Store

SCRIPT = Path(__file__).resolve()
COUNT = 4096
MIDDLE = b'02048'
EDITS = {MIDDLE: b'new', b'00000': None, b'04095': b''}


def require(test, detail):
    if not test:
        raise AssertionError(detail)


def open_store(root, indexed):
    return Store(root, indexed=True) if indexed else Store(root)


def records(donor=False):
    for i in range(COUNT):
        key = f'{i:05d}'.encode()
        seed = b'donor' + key if donor and key == MIDDLE else key
        yield key, hashlib.shake_256(seed).digest(2048)


def seed(root, indexed, donor=False):
    root.mkdir()
    digest = hashlib.sha256()
    with (root / 'store.pages').open('xb') as f:
        f.write(encode_page(BEGIN, COUNT, b''))
        for key, value in records(donor):
            payload = encode_entry(key, value)
            f.write(encode_page(ROWS, COUNT, payload))
            digest.update(payload)
            f.write(encode_page(ROWS, COUNT, payload)) if False else None
        f.write(encode_page(SEAL, COUNT, digest.digest()))
    with open_store(root, indexed) as store:
        require(store.compact().base_revision == COUNT, 'checkpoint revision')


def cold(root, key, indexed, wal_bytes):
    with count_reads() as counter:
        with open_store(root, indexed) as store:
            view = store.snapshot()
            value = view.get(key)
            n = counter[0]
    expected = dict(records())
    if wal_bytes:
        expected.update(EDITS)
    require(value == expected.get(key), (key, value))
    require(view.revision == COUNT + bool(wal_bytes), view.revision)
    print('cold', key.hex(), 'bytes', n, 'value', None if value is None else value[:8].hex(), flush=True)
    require(n > 0, 'read path was not observed')
    if not indexed and not wal_bytes:
        require(n == 4098 * PAGE_SIZE, ('V1 calibration', n))
    if indexed:
        require(n <= 65536 + wal_bytes, (key, n, wal_bytes))


def batch_view(snap):
    return (snap.revision, *(snap.get(key) for key in EDITS))


def interleave(store, stage):
    old = store.snapshot()
    gate = Barrier(2, timeout=15)

    def writer():
        gate.wait()
        return store.commit(EDITS)

    def reader():
        gate.wait()
        return batch_view(store.snapshot())

    with ThreadPoolExecutor(max_workers=2) as workers:
        w = workers.submit(writer)
        r = workers.submit(reader)
        revision = w.result(timeout=30)
        seen = r.result(timeout=30)
    original = dict(records())
    before = (COUNT, *(original[k] for k in EDITS))
    after = (COUNT + 1, *EDITS.values())
    require(seen in (before, after), ('mixed snapshot', seen))
    require(revision == after[0] and stage.revision == COUNT, revision)
    return old, before, after


def publish(root, indexed, cut):
    with open_store(root, indexed) as store, store.stage_checkpoint() as stage:
        old, before, after = interleave(store, stage)
        replace = os.replace

        def boundary(src, dst, *args, **kwargs):
            active = Path(dst).name == 'store.pages'
            if active and cut == 'before':
                os._exit(81)
            result = replace(src, dst, *args, **kwargs)
            if active and cut == 'after':
                os._exit(82)
            return result

        with patch.object(os, 'replace', boundary):
            stage.publish()
        require(cut == 'live', 'publication boundary was not observed')
        live = store.snapshot()
    require(batch_view(old) == before and batch_view(live) == after, 'snapshot after close')
    print('closed snapshots', old.revision, old.get(MIDDLE)[:8].hex(), live.revision, live.get(MIDDLE).hex())


def check_reopen(root, indexed, phase):
    original = dict(records())
    original.update(EDITS)
    del original[b'00000']
    with open_store(root, indexed) as store:
        view = store.snapshot()
        require(view.items() == tuple(sorted(original.items())), phase)
        require(batch_view(view) == (COUNT + 1, *EDITS.values()), phase)
        print('reopened', phase, view.revision, [view.get(k) for k in EDITS], flush=True)


def child(*args, expected=0):
    cmd = [sys.executable, '-B', str(SCRIPT), *map(str, args)]
    code = subprocess.run(cmd, timeout=120).returncode
    require(code == expected, (args, code, expected))
    return code


def wal_faults(root, indexed):
    journal = root / 'store.pages'
    next_page = encode_page(BATCH, COUNT + 2, encode_entry(b'last', b'pending'))
    size = journal.stat().st_size
    with journal.open('ab') as f:
        f.write(next_page[:2048])
    with open_store(root, indexed) as store:
        view = store.snapshot()
        require(store.discarded_tail_bytes == 2048 and journal.stat().st_size == size, 'short tail')
        require(batch_view(view) == (COUNT + 1, *EDITS.values()) and view.get(b'last') is None, 'partial batch')
    with journal.open('ab') as f:
        f.write(encode_page(BATCH, COUNT + 3, encode_entry(b'last', b'late')))
        f.write(next_page)
    before = journal.read_bytes()
    try:
        with open_store(root, indexed):
            raise AssertionError('reordered WAL accepted')
    except CorruptStore as error:
        require(journal.read_bytes() == before, 'changed rejected WAL')
        print('reordered', type(error).__name__, 'bytes', len(before))


def calibrate(path):
    with count_reads() as total, path.open('rb', buffering=0) as f:
        f.read(17)
        os.pread(f.fileno(), 17, 0)
        with mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_READ) as m:
            require(m[4095:4097] == m[4095:4097], 'mapping calibration')
        require(total[0] == 8226, ('uncalibrated', total[0]))


def exercise(indexed):
    from shutil import copytree
    with TemporaryDirectory() as temp:
        base = Path(temp) / 'base'
        seed(base, indexed)
        calibrate(base / 'store.pages')
        mode = 'indexed' if indexed else 'default'
        for key in (b'00000', MIDDLE, b'04095', b'02048!', bytes([0]), bytes([255])):
            child('cold', base, mode, key.hex(), 0)
        for phase, exitcode in [('live', 0), ('before', 81), ('after', 82)]:
            root = Path(temp) / phase
            copytree(base, root)
            code = child('publish', root, mode, phase, expected=exitcode)
            print('writer', phase, 'exit', code, flush=True)
            check_reopen(root, indexed, phase)
            child('cold', root, mode, MIDDLE.hex(), PAGE_SIZE)
        wal_faults(root, indexed)
        if not indexed:
            from page_fault import check
            donor = Path(temp) / 'donor'
            seed(donor, False, donor=True)
            check(base, 'store.pages', 2049 * PAGE_SIZE, MIDDLE, False,
                  (donor, 'store.pages', 2049 * PAGE_SIZE))
        check_key_shapes(Path(temp) / 'keys', indexed)


def check_key_shapes(root, indexed):
    root.mkdir()
    rows = {b'x' * 253 + i.to_bytes(2, 'big'): bytes([i]) * (i * 11) for i in range(90)}
    with open_store(root, indexed) as store:
        for key, value in rows.items():
            store.commit({key: value})
        store.compact()
    with open_store(root, indexed) as store:
        view = store.snapshot()
        require(view.items() == tuple(sorted(rows.items())), 'variable rows')
        for key, value in rows.items():
            require(view.get(key) == value and view.get(key[:-1]) is None, key)


def main():
    parser = argparse.ArgumentParser()
    sub = parser.add_subparsers(dest='action', required=True)
    for action in ('demo', 'verify'):
        p = sub.add_parser(action)
        p.add_argument('--indexed', action='store_true')
    for action in ('seed', 'cold', 'publish'):
        p = sub.add_parser(action)
        p.add_argument('root', type=Path)
        p.add_argument('mode', choices=['indexed', 'default'])
        if action == 'seed':
            p.add_argument('--donor', action='store_true')
        if action == 'cold':
            p.add_argument('key')
            p.add_argument('wal_bytes', type=int)
        if action == 'publish':
            p.add_argument('phase', choices=['live', 'before', 'after'])
    args = parser.parse_args()
    if args.action in ('demo', 'verify'):
        if args.action == 'demo':
            demo.main()
        else:
            subprocess.run([sys.executable, '-B', '-m', 'unittest', 'discover', '-s', 'tests', '-v'], check=True)
        indexed = args.indexed or 'indexed' in inspect.signature(Store).parameters
        print('workload mode', 'indexed' if indexed else 'default', flush=True)
        exercise(indexed)
    elif args.action == 'seed':
        seed(args.root, args.mode == 'indexed', args.donor)
    elif args.action == 'cold':
        cold(args.root, bytes.fromhex(args.key), args.mode == 'indexed', args.wal_bytes)
    else:
        publish(args.root, args.mode == 'indexed', args.phase)


if __name__ == '__main__':
    main()
