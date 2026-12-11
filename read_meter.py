"""Observe Python binary file I/O in an isolated point-query process."""
import _io
import _pyio
import builtins
import io
import mmap
import os
import sys
from pathlib import Path
from contextlib import ExitStack, contextmanager
from unittest.mock import patch

PAGE = 4096


class MappedReads:
    def __init__(self, mapping, offset, charge):
        self.mapping = mapping
        self.offset = offset
        self.pages = set()
        self.charge = charge

    def touch(self, positions):
        for page in positions:
            if page not in self.pages:
                self.pages.add(page)
                self.charge(PAGE)

    def span(self, start, stop):
        if stop > start:
            self.touch(range((self.offset + start) // PAGE, (self.offset + stop - 1) // PAGE + 1))

    def __len__(self):
        return len(self.mapping)

    def __getitem__(self, key):
        result = self.mapping[key]
        if isinstance(key, slice):
            indices = range(*key.indices(len(self)))
            if indices and abs(indices.step) <= PAGE:
                self.span(min(indices[0], indices[-1]), max(indices[0], indices[-1]) + 1)
            else:
                self.touch((self.offset + i) // PAGE for i in indices)
        else:
            start = key % len(self)
            self.span(start, start + 1)
        return result

    def read(self, n=-1):
        start = self.tell()
        data = self.mapping.read(n)
        self.span(start, start + len(data))
        return data

    def read_byte(self):
        start = self.tell()
        result = self.mapping.read_byte()
        self.span(start, start + 1)
        return result

    def seek(self, *args):
        return self.mapping.seek(*args)

    def tell(self):
        return self.mapping.tell()

    def size(self):
        return self.mapping.size()

    def close(self):
        self.mapping.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


@contextmanager
def count_reads():
    total = [0]

    def charge(n):
        total[0] += n

    class Raw(io.FileIO):
        def read(self, size=-1):
            if size is None or size < 0:
                return self.readall()
            data = super().read(size)
            charge(len(data))
            return data

        def readall(self):
            data = super().readall()
            charge(len(data))
            return data

        def readinto(self, buf):
            n = super().readinto(buf)
            charge(n)
            return n

    def counted(fn, vector):
        def call(*args, **kwargs):
            result = fn(*args, **kwargs)
            charge(result if vector else len(result))
            return result
        return call

    real_map = mmap.mmap

    def mapped(fd, length, *args, **kwargs):
        mapping = real_map(fd, length, *args, **kwargs)
        if fd < 0:
            return mapping
        offset = args[3] if len(args) > 3 else kwargs.get('offset', 0)
        return MappedReads(mapping, offset, charge)

    with ExitStack() as stack:
        aliases = {}

        def use(obj, name, new):
            aliases[id(getattr(obj, name))] = new
            stack.enter_context(patch.object(obj, name, new))

        for name in ('BufferedReader', 'BufferedRandom', 'BufferedWriter', 'TextIOWrapper'):
            use(_pyio, name, getattr(io, name))
        for module in (_pyio, _io, io):
            use(module, 'FileIO', Raw)
        for module in (builtins, _io, io):
            use(module, 'open', _pyio.open)
        for name in ('read', 'pread', 'readv', 'preadv'):
            if hasattr(os, name):
                use(os, name, counted(getattr(os, name), name.endswith('v')))
        use(mmap, 'mmap', mapped)
        here = Path(__file__).resolve().parent
        for module in tuple(sys.modules.values()):
            source = getattr(module, '__file__', None)
            if not source or not Path(source).resolve().is_relative_to(here):
                continue
            for name, item in tuple(vars(module).items()):
                replacement = aliases.get(id(item))
                if replacement is not None:
                    stack.enter_context(patch.object(module, name, replacement))
        yield total
