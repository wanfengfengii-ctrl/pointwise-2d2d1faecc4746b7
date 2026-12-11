"""Binary page and record encoding for Stonepage."""

import struct
import zlib

PAGE_SIZE = 4096
MAX_KEY = 255
MAX_VALUE = 2048
BEGIN, ROWS, SEAL, BATCH = range(1, 5)
_HEADER = struct.Struct(">4sBQI")
_CRC = struct.Struct(">I")
_ROW = struct.Struct(">HH")
_MAGIC = b"SPG1"
_DELETED = 65535
MAX_PAYLOAD = PAGE_SIZE - _HEADER.size - _CRC.size


class CorruptStore(ValueError):
    """The active image cannot be recovered under the page format contract."""


def encode_page(kind: int, revision: int, payload: bytes) -> bytes:
    if len(payload) > MAX_PAYLOAD:
        raise ValueError("page payload exceeds capacity")
    body = (_HEADER.pack(_MAGIC, kind, revision, len(payload)) + payload).ljust(
        PAGE_SIZE - _CRC.size, b"\0"
    )
    return body + _CRC.pack(zlib.crc32(body))


def decode_page(raw: bytes) -> tuple[int, int, bytes]:
    if len(raw) != PAGE_SIZE:
        raise CorruptStore("incomplete checkpoint page")
    body = raw[:-_CRC.size]
    if zlib.crc32(body) != _CRC.unpack(raw[-_CRC.size:])[0]:
        raise CorruptStore("page checksum mismatch")
    magic, kind, revision, size = _HEADER.unpack_from(body)
    if magic != _MAGIC or size > MAX_PAYLOAD:
        raise CorruptStore("invalid page header")
    end = _HEADER.size + size
    if any(body[end:]):
        raise CorruptStore("nonzero page padding")
    return kind, revision, body[_HEADER.size:end]


def encode_entry(key: bytes, value: bytes | None) -> bytes:
    if not isinstance(key, bytes) or not 1 <= len(key) <= MAX_KEY:
        raise ValueError("key must be 1 to 255 bytes")
    if value is None:
        return _ROW.pack(len(key), _DELETED) + key
    if not isinstance(value, bytes) or len(value) > MAX_VALUE:
        raise ValueError("value must be at most 2048 bytes or None")
    return _ROW.pack(len(key), len(value)) + key + value


def decode_entries(payload: bytes, *, allow_deletes: bool) -> dict[bytes, bytes | None]:
    if not payload:
        raise CorruptStore("empty entry page")
    rows = {}
    position = 0
    previous = b""
    while position < len(payload):
        if len(payload) - position < _ROW.size:
            raise CorruptStore("incomplete entry header")
        key_size, value_size = _ROW.unpack_from(payload, position)
        key_start = position + _ROW.size
        key_end = key_start + key_size
        deleted = value_size == _DELETED
        if not 1 <= key_size <= MAX_KEY:
            raise CorruptStore("invalid key size")
        if (deleted and not allow_deletes) or (not deleted and value_size > MAX_VALUE):
            raise CorruptStore("invalid entry value")
        position = key_end if deleted else key_end + value_size
        if position > len(payload):
            raise CorruptStore("incomplete entry")
        key = payload[key_start:key_end]
        if key <= previous:
            raise CorruptStore("entry keys are not strictly ordered")
        rows[key] = None if deleted else payload[key_end:position]
        previous = key
    return rows
