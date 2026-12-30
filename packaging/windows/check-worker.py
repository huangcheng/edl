"""Reject source paths, debug data and unexpected files in portable worker packages."""

import re
import struct
import sys
import zipfile
import zlib


def check(data):
    if re.search(rb"(?i)(?:[a-z]:[\\/](?!/)[^\x00-\x1f]|/(?:users|home|private|src|work|tmp|root|build|opt)/|(?:^|[^a-z0-9])_build/)", data):
        raise ValueError("Unexpected build path in worker package")


def scan(filename):
    with zipfile.ZipFile(filename) as archive:
        for name in archive.namelist():
            if not re.fullmatch(r"ebin/\w+\.(beam|app)|licenses/(cowboy|ranch|cowlib)\.txt|worker\.config", name):
                raise ValueError("Unexpected package entry")
            data = archive.read(name)
            if not name.endswith(".beam"):
                check(data)
                continue
            if not data.startswith(b"FOR1") or data[8:12] != b"BEAM":
                raise ValueError("Invalid bytecode")
            offset = 12
            while offset < len(data):
                tag, size = struct.unpack_from(">4sI", data, offset)
                if tag in (b"Dbgi", b"Line", b"CInf", b"Abst", b"Docs"):
                    raise ValueError("Debug metadata in worker")
                chunk = data[offset + 8 : offset + 8 + size]
                if tag == b"LitT":
                    chunk = zlib.decompress(chunk[4:]) if chunk[:4] != bytes(4) else chunk[4:]
                if tag != b"Code":  # Instructions reference strings and literals by index.
                    check(chunk)
                offset += 8 + ((size + 3) & ~3)
            if offset != len(data):
                raise ValueError("Invalid chunk length")


if __name__ == "__main__":
    scan(sys.argv[1])
