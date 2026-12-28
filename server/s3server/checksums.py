"""Additional S3 checksums. CRC32C and CRC64NVME use awscrt when installed;
the pure Python fallback is correct but slow (a few MB/s)."""
import base64
import hashlib
import zlib


def _table(poly):
    table = []
    for n in range(256):
        for _ in range(8):
            n = (n >> 1) ^ poly if n & 1 else n >> 1
        table.append(n)
    return table


def _pure_crc(poly, bits):
    table, mask = _table(poly), (1 << bits) - 1

    def update(data, previous=0):
        crc = previous ^ mask
        for byte in data:
            crc = table[(crc ^ byte) & 0xFF] ^ (crc >> 8)
        return crc ^ mask
    return update


pure_crc32c = _pure_crc(0x82F63B78, 32)
pure_crc64nvme = _pure_crc(0x9A6C9329AC4BC9B5, 64)

try:
    from awscrt.checksums import crc32c, crc64nvme
    ACCELERATED = True
except ImportError:
    crc32c, crc64nvme = pure_crc32c, pure_crc64nvme
    ACCELERATED = False


class _Crc:
    def __init__(self, function, size):
        self.function, self.size, self.value = function, size, 0

    def update(self, data):
        self.value = self.function(data, self.value)

    def digest(self):
        return self.value.to_bytes(self.size, "big")


ALGORITHMS = {
    "CRC32": lambda: _Crc(zlib.crc32, 4),
    "CRC32C": lambda: _Crc(crc32c, 4),
    "CRC64NVME": lambda: _Crc(crc64nvme, 8),
    "SHA1": hashlib.sha1,
    "SHA256": hashlib.sha256,
}


def b64(raw):
    return base64.b64encode(raw).decode()


def composite(algorithm, part_values):
    """Checksum of checksums used by multipart uploads."""
    h = ALGORITHMS[algorithm]()
    h.update(b"".join(base64.b64decode(v) for v in part_values))
    return f"{b64(h.digest())}-{len(part_values)}"
