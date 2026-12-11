#!/usr/bin/env python3
"""Minimal stand-in for the `hdfs dfs` command used in the unit tests.

Maps HDFS paths onto a local folder (env FAKE_HDFS_ROOT) and supports the
sub-commands used by the ingestion service: -mkdir -p, -put -f, -rm -r -f,
-mv and -cat.
"""
import os
import shutil
import sys
from pathlib import Path

root = Path(os.environ["FAKE_HDFS_ROOT"])


def local(p: str) -> Path:
    return root / p.lstrip("/")


args = [a for a in sys.argv[1:] if a != "dfs"]
while args and args[0] == "-D":  # generic options such as -D dfs.replication=1
    args = args[2:]
cmd, rest = args[0], [a for a in args[1:] if not a.startswith("-")]
if cmd == "-mkdir":
    local(rest[0]).mkdir(parents=True, exist_ok=True)
elif cmd == "-put":
    *sources, target = rest
    for s in sources:
        shutil.copy(s, local(target) / Path(s).name)
elif cmd == "-rm":
    shutil.rmtree(local(rest[0]), ignore_errors=True)
elif cmd == "-mv":
    shutil.move(local(rest[0]), local(rest[1]))
elif cmd == "-cat":
    p = local(rest[0])
    if not p.exists():
        print(f"cat: {rest[0]}: No such file or directory", file=sys.stderr)
        sys.exit(1)
    # like the real client, print a log line before the content
    sys.stdout.write("WARN NativeCodeLoader: Unable to load native-hadoop library\n")
    sys.stdout.write(p.read_text())
else:
    sys.exit(f"unsupported: {cmd}")
