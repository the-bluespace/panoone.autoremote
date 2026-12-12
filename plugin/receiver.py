"""Receive one bounded batch on the SSH server; stdout contains only verified receipts."""
import hashlib
import json
import os
import stat
import sys
import tempfile
from pathlib import Path, PurePosixPath


def digest(path):
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            value.update(block)
    return value.hexdigest()


def sync_directory(path):
    fd = os.open(str(path), os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def receive(stream):
    header = json.loads(stream.readline(512 * 1024))
    root = Path(header["root"])
    if not root.is_absolute():
        raise ValueError("Expected an absolute destination")
    root.mkdir(parents=True, exist_ok=True)
    root = root.resolve()
    receipts = []
    for item in header["files"]:
        relative = PurePosixPath(item["name"])
        if relative.is_absolute() or ".." in relative.parts or not relative.name:
            raise ValueError("Invalid relative filename")
        dest = root / relative
        parent = dest.parent
        if os.path.commonpath([str(root), str(parent.resolve())]) != str(root):
            raise ValueError("Destination escapes the selected directory")
        parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=str(parent), prefix=".autoremote-", delete=False) as temp:
            staging = Path(temp.name)
        try:
            remaining = item["bytes"]
            with staging.open("wb") as out:
                while remaining > 0:
                    block = stream.read(min(1024 * 1024, remaining))
                    if not block:
                        raise EOFError("Incomplete transfer")
                    out.write(block)
                    remaining -= len(block)
                out.flush()
                os.fsync(out.fileno())
            if digest(staging) != item["sha"]:
                receipts.append({"id": item["id"], "error": "SHA-256 mismatch"})
                continue
            try:
                os.link(str(staging), str(dest))
            except FileExistsError:
                mode = dest.lstat().st_mode
                if not stat.S_ISREG(mode) or digest(dest) != item["sha"]:
                    receipts.append({"id": item["id"], "error": "Different file already exists: " + str(relative)})
                    continue
            sync_directory(parent)
            receipts.append({"id": item["id"], "sha": item["sha"]})
        finally:
            staging.unlink()
    return receipts


if __name__ == "__main__":
    print(json.dumps(receive(sys.stdin.buffer)))
