import struct
import zlib

from .errors import VolumeError

HEADER = struct.Struct(">4sIII")
MAGIC = b"GWL1"
MAX_FRAME = 8 * 1024 * 1024
MASK = 0xFFFFFFFF


def pack(payload):
    size = len(payload)
    if not 1 <= size <= MAX_FRAME:
        raise ValueError("WAL 帧超过允许大小")
    return HEADER.pack(MAGIC, size, size ^ MASK, zlib.crc32(payload)) + payload


def read_frame(stream):
    header = stream.read(HEADER.size)
    if not header:
        return "end", None
    if len(header) < HEADER.size:
        return "torn-tail", None
    magic, size, check_size, checksum = HEADER.unpack(header)
    if magic != MAGIC or not 1 <= size <= MAX_FRAME or check_size != size ^ MASK:
        raise VolumeError("wal-header", "WAL 帧头损坏")
    payload = stream.read(size)
    if len(payload) < size:
        return "torn-tail", None
    if zlib.crc32(payload) != checksum:
        raise VolumeError("wal-checksum", "完整 WAL 帧的校验不符")
    return "frame", payload
