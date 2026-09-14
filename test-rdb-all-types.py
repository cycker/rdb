#!/usr/bin/env python3
"""Write all common Redis/Valkey types, SAVE RDB, analyze with rdb binary.

Default targets:
  6366 Redis 7.2   6367 Redis 7.4   6368 Valkey 8   6369 Valkey 9

Examples:
  ./test-rdb-all-types.py
  ./test-rdb-all-types.py --ports 6369
  ./test-rdb-all-types.py --host 127.0.0.1 --password x --outdir /tmp/rdb-type-test
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Tuple

try:
    import redis
except ImportError:
    print("redis-py required: pip install redis", file=sys.stderr)
    sys.exit(1)

SCRIPT_DIR = Path(__file__).resolve().parent
DEFAULT_RDB_BIN = SCRIPT_DIR / "rdb"
DEFAULT_PORTS = (6366, 6367, 6368, 6369)


@dataclass
class PortResult:
    port: int
    label: str = ""
    header: str = ""
    dbsize: int = 0
    key_count: int = 0
    type_counts: Dict[str, int] = field(default_factory=dict)
    encodings: Dict[str, int] = field(default_factory=dict)
    field_ttl_hashes: List[Tuple[str, str, List[str]]] = field(default_factory=list)
    rdb_path: str = ""
    error: str = ""
    hexpire: bool = False


def connect(host: str, port: int, password: str, timeout: float = 3.0) -> redis.Redis:
    return redis.Redis(
        host=host,
        port=port,
        password=password or None,
        decode_responses=True,
        socket_connect_timeout=timeout,
        socket_timeout=timeout,
    )


def server_label(r: redis.Redis) -> str:
    info = r.info("server")
    vver = info.get("valkey_version")
    name = info.get("server_name", "")
    ver = info.get("redis_version", "unknown")
    if vver:
        return f"valkey-{vver}"
    if name and name != "redis":
        return f"{name}-{ver}"
    return f"redis-{ver}"


def supports_hexpire(r: redis.Redis) -> bool:
    try:
        # unknown command raises ResponseError; missing key returns ints / list
        r.execute_command("HEXPIRE", "__rdb_hexpire_probe__", 1, "FIELDS", 1, "a")
        return True
    except redis.ResponseError as e:
        msg = str(e).lower()
        if "unknown command" in msg:
            return False
        # other errors (e.g. wrong type) still mean command exists
        return True
    except redis.RedisError:
        return False


def write_all_types(r: redis.Redis, port: int) -> Tuple[int, bool]:
    """Write sample keys. Returns (dbsize, hexpire_used)."""
    prefix = f"t:{port}"
    print(f"  FLUSHDB + write types (prefix={prefix}:*)")
    r.flushdb()

    # string
    r.set(f"{prefix}:str", "hello-string")
    r.set(f"{prefix}:str:ttl", "will-expire", ex=7200)
    r.set(f"{prefix}:str:int", "12345")
    r.set(f"{prefix}:emptystr", "")

    # hash
    r.hset(f"{prefix}:hash", mapping={"f1": "v1", "f2": "v2", "f3": "v3"})
    r.hset(f"{prefix}:hash:one", mapping={"only": "one"})

    hexpire_used = False
    if supports_hexpire(r):
        print(f"  HEXPIRE supported -> set field TTL on {prefix}:hash:ex")
        r.hset(f"{prefix}:hash:ex", mapping={"a": "1", "b": "2", "c": "3"})
        r.execute_command("HEXPIRE", f"{prefix}:hash:ex", 3600, "FIELDS", 2, "a", "c")
        hexpire_used = True
    else:
        print("  HEXPIRE not supported (skip field TTL hash)")

    # list / set / zset
    r.rpush(f"{prefix}:list", "l1", "l2", "l3")
    r.sadd(f"{prefix}:set", "s1", "s2", "s3")
    r.zadd(f"{prefix}:zset", {"m1": 1.0, "m2": 2.5, "m3": 3.0})

    # stream
    r.xadd(f"{prefix}:stream", {"field1": "val1", "field2": "val2"})
    r.xadd(f"{prefix}:stream", {"field1": "val3"})

    n = int(r.dbsize())
    print(f"  DBSIZE={n}")
    return n, hexpire_used


def run_rdb(rdb_bin: Path, args: Sequence[str], quiet_stderr: bool = True) -> None:
    cmd = [str(rdb_bin), *args]
    stderr = subprocess.DEVNULL if quiet_stderr else None
    p = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=stderr, text=True)
    if p.returncode != 0:
        # retry with stderr visible for diagnosis
        p2 = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
        raise RuntimeError(
            f"rdb failed ({p2.returncode}): {' '.join(cmd)}\n{p2.stderr or p2.stdout}"
        )


def iter_json_objects(path: Path):
    """Yield objects from JSONL or rdb json array-ish file."""
    if not path.is_file():
        return
    with path.open() as f:
        for line in f:
            s = line.strip().rstrip(",")
            if not s or s in ("[", "]"):
                continue
            try:
                yield json.loads(s)
            except json.JSONDecodeError:
                continue


def summarize_outputs(keys_path: Path, values_path: Path) -> Tuple[Counter, Counter, List[Tuple[str, str, List[str]]], int]:
    types: Counter = Counter()
    encodings: Counter = Counter()
    field_ttl: List[Tuple[str, str, List[str]]] = []
    key_count = 0

    for o in iter_json_objects(keys_path):
        key_count += 1
        types[o.get("type", "?")] += 1
        encodings[o.get("encoding") or "?"] += 1

    for o in iter_json_objects(values_path):
        fe = o.get("field_expire") or {}
        enc = o.get("encoding") or ""
        if fe:
            field_ttl.append((o.get("key", ""), enc, sorted(fe.keys())))
        elif enc == "hash2":
            field_ttl.append((o.get("key", ""), "hash2", []))

    return types, encodings, field_ttl, key_count


def analyze_rdb(
    *,
    host: str,
    port: int,
    label: str,
    rdb_src: Path,
    outdir: Path,
    rdb_bin: Path,
    regex_prefix: str,
) -> PortResult:
    work = outdir / f"{port}-{label}"
    work.mkdir(parents=True, exist_ok=True)

    dump_name = f"dump.rdb-0-16383-master-{host.replace('.', '-')}-{port}"
    dump_path = work / dump_name
    shutil.copy2(rdb_src, dump_path)

    header = dump_path.read_bytes()[:9].decode("ascii", errors="replace")
    size = dump_path.stat().st_size
    print(f"  RDB header: {header}")
    print(f"  size: {size} bytes")

    keys_path = work / "keys.jsonl"
    values_path = work / "values.json"
    pattern = f"^{regex_prefix}"
    run_rdb(rdb_bin, ["-c", "keys", "-regex", pattern, "-o", str(keys_path), str(dump_path)])
    run_rdb(rdb_bin, ["-c", "json", "-regex", pattern, "-o", str(values_path), str(dump_path)])

    types, encodings, field_ttl, key_count = summarize_outputs(keys_path, values_path)
    print(f"  keys.jsonl lines: {key_count}")
    print(f"  type counts: {dict(types)}")
    print(f"  encodings: {dict(encodings)}")
    if field_ttl:
        print("  field TTL hashes:")
        for k, enc, fs in field_ttl:
            print(f"    {k} encoding={enc} fields={fs}")

    return PortResult(
        port=port,
        label=label,
        header=header,
        key_count=key_count,
        type_counts=dict(types),
        encodings=dict(encodings),
        field_ttl_hashes=field_ttl,
        rdb_path=str(dump_path),
    )


def process_port(
    host: str,
    port: int,
    password: str,
    outdir: Path,
    rdb_bin: Path,
) -> PortResult:
    print(f"======== port {port} ========")
    try:
        r = connect(host, port, password)
        if r.ping() is not True:
            return PortResult(port=port, error="PING failed")
    except redis.RedisError as e:
        print(f"  SKIP: cannot connect {host}:{port}: {e}")
        return PortResult(port=port, error=str(e))

    label = server_label(r)
    data_dir = Path(r.config_get("dir")["dir"])
    print(f"  server: {label}")
    print(f"  dir: {data_dir}")

    dbsize, hexpire = write_all_types(r, port)
    print("  SAVE...")
    r.save()
    rdb_src = data_dir / "dump.rdb"
    if not rdb_src.is_file():
        err = f"dump.rdb not found at {rdb_src}"
        print(f"  ERROR: {err}")
        return PortResult(port=port, label=label, dbsize=dbsize, hexpire=hexpire, error=err)

    result = analyze_rdb(
        host=host,
        port=port,
        label=label,
        rdb_src=rdb_src,
        outdir=outdir,
        rdb_bin=rdb_bin,
        regex_prefix=f"t:{port}:",
    )
    result.dbsize = dbsize
    result.hexpire = hexpire
    print()
    return result


def write_summary(outdir: Path, results: List[PortResult]) -> Path:
    summary_txt = outdir / "summary.txt"
    summary_json = outdir / "summary.json"
    lines = []
    payload = []
    for res in results:
        if res.error and not res.rdb_path:
            line = f"port={res.port} error={res.error}"
        else:
            line = (
                f"port={res.port} label={res.label} header={res.header} "
                f"keys={res.key_count} hexpire={res.hexpire} rdb={res.rdb_path}"
            )
            if res.error:
                line += f" error={res.error}"
        lines.append(line)
        payload.append({
            "port": res.port,
            "label": res.label,
            "header": res.header,
            "dbsize": res.dbsize,
            "key_count": res.key_count,
            "hexpire": res.hexpire,
            "type_counts": res.type_counts,
            "encodings": res.encodings,
            "field_ttl_hashes": [
                {"key": k, "encoding": enc, "fields": fs}
                for k, enc, fs in res.field_ttl_hashes
            ],
            "rdb_path": res.rdb_path,
            "error": res.error,
        })
    summary_txt.write_text("\n".join(lines) + "\n")
    summary_json.write_text(json.dumps(payload, indent=2, ensure_ascii=False) + "\n")
    return summary_txt


def parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Write all Redis/Valkey types, SAVE, analyze with rdb")
    p.add_argument("--host", default=os.environ.get("HOST", "127.0.0.1"))
    p.add_argument("--password", default=os.environ.get("PASS", "x"))
    p.add_argument(
        "--ports",
        nargs="+",
        type=int,
        default=None,
        help=f"ports to test (default: {' '.join(map(str, DEFAULT_PORTS))})",
    )
    p.add_argument(
        "--outdir",
        default=os.environ.get("OUTDIR", ""),
        help="output directory (default: /tmp/rdb-type-test-<timestamp>)",
    )
    p.add_argument(
        "--rdb",
        default=os.environ.get("RDB_BIN", str(DEFAULT_RDB_BIN)),
        help="path to rdb binary",
    )
    return p.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = parse_args(argv)
    ports = args.ports or list(DEFAULT_PORTS)
    outdir = Path(args.outdir) if args.outdir else Path(
        f"/tmp/rdb-type-test-{datetime.now().strftime('%Y%m%d%H%M%S')}"
    )
    rdb_bin = Path(args.rdb)
    if not rdb_bin.is_file() or not os.access(rdb_bin, os.X_OK):
        print(f"rdb binary not found/executable: {rdb_bin}", file=sys.stderr)
        return 1

    outdir.mkdir(parents=True, exist_ok=True)
    print(f"OUTDIR={outdir}")
    print(f"RDB_BIN={rdb_bin}")
    print(f"HOST={args.host} PORTS={ports}")
    print()

    results = [
        process_port(args.host, port, args.password, outdir, rdb_bin)
        for port in ports
    ]
    summary = write_summary(outdir, results)

    print("======== SUMMARY ========")
    print(summary.read_text(), end="")
    print()
    print(f"Artifacts under: {outdir}")
    print("  each port: keys.jsonl  values.json  dump.rdb-*")
    print(f"  summary: {summary}  {outdir / 'summary.json'}")

    if any(r.error and not r.rdb_path for r in results):
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
