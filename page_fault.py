"""Inject one fault into a closed disposable copy; offsets refer to actual files."""
import argparse
from pathlib import Path
from shutil import copytree
from tempfile import TemporaryDirectory

from checkpoint_lab import open_store, records, require
from pageformat import PAGE_SIZE
from stonepage import CorruptStore


def location(root, name, offset):
    path = (root / name).resolve(strict=True)
    require(path.is_relative_to(root.resolve()), 'location outside image')
    require(offset >= 0 and offset < path.stat().st_size, 'offset outside file')
    return path


def check(root, name, offset, key, indexed, donor=None, remote=False):
    expected = dict(records()).get(key)
    with open_store(root, indexed) as healthy:
        require(healthy.snapshot().get(key) == expected, 'source image mismatch')
    with TemporaryDirectory() as temp:
        copy = Path(temp) / 'case'
        copytree(root, copy)
        path = location(copy, name, offset)
        with path.open('r+b') as target:
            target.seek(offset)
            if donor is None:
                before = target.read(1)
                replacement = bytes([before[0] ^ 1])
            else:
                other_root, other_name, other_offset = donor
                with location(other_root, other_name, other_offset).open('rb') as other:
                    other.seek(other_offset)
                    replacement = other.read(PAGE_SIZE)
                before = target.read(PAGE_SIZE)
                require(len(before) == len(replacement) == PAGE_SIZE, 'partial injection')
                require(before != replacement, 'identical pages')
            target.seek(offset)
            target.write(replacement)
        at = 'open'
        try:
            with open_store(copy, indexed) as damaged:
                snap = damaged.snapshot()
                at = 'get'
                value = snap.get(key)
                if not remote:
                    raise AssertionError(('damaged lookup returned', key, value))
                require(value == expected, 'unaffected query changed')
                at = 'items'
                snap.items()
            raise AssertionError('full scan missed damaged page')
        except CorruptStore as exc:
            print('damaged', name, offset, at, type(exc).__name__, flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('root', type=Path)
    parser.add_argument('mode', choices=['default', 'indexed'])
    parser.add_argument('file')
    parser.add_argument('offset', type=int)
    parser.add_argument('key_hex')
    parser.add_argument('--remote', action='store_true')
    parser.add_argument('--donor', nargs=3, metavar=('DIRECTORY', 'FILE', 'OFFSET'))
    args = parser.parse_args()
    donor = None
    if args.donor:
        root, file, offset = args.donor
        donor = Path(root), file, int(offset)
    check(args.root, args.file, args.offset, bytes.fromhex(args.key_hex), args.mode == 'indexed', donor, args.remote)


if __name__ == '__main__':
    main()
