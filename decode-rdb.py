#!/usr/bin/env python3
import argparse
import json
import os
import pathlib
import re
import shutil
import subprocess
import sys
import threading
import time
import logging

"""
Batch decode dump.rdb-* with the local ./rdb binary.

./decode-rdb.py --dir /data/dbbak/get_keys_pattern/ --pattern ".*" --thread 16
./decode-rdb.py --dir /data/dbbak/get_keys_pattern/ --keys --pattern ".*"
./decode-rdb.py --dir /data/dbbak/get_keys_pattern/ --check-slot

--keys writes json/keys.dump.rdb-* (JSONL metadata) and json/keys.txt (one key per line).
"""

# require ./rdb (or rdb on PATH)
# require python version 3.6 or higher

logging.basicConfig(level=logging.DEBUG, stream=sys.stdout,
                    format='%(asctime)s.%(msecs)03d %(levelname)s %(module)s - %(funcName)s: %(message)s',
                    datefmt='%Y-%m-%d %H:%M:%S')
logger = logging.getLogger('')

lock = threading.Lock()
file_num = 0
success_file_num = 0
fail_file_num = 0
record_total = 0
line_total = 0
file_stats = []  # (rdb_file_name, out_file, lines, records, retcode)
rdb_bin = './rdb'
threadLimiter = None


def my_exit(msg):
    print("exit, msg:" + msg)
    sys.exit(1)


def resolve_rdb_bin(explicit: str) -> str:
    candidates = []
    if explicit:
        candidates.append(explicit)
    script_dir = os.path.dirname(os.path.abspath(__file__))
    candidates.append(os.path.join(script_dir, 'rdb'))
    candidates.append('./rdb')
    which = shutil.which('rdb')
    if which:
        candidates.append(which)
    for c in candidates:
        if c and os.path.isfile(c) and os.access(c, os.X_OK):
            return c
    my_exit('rdb binary not found (tried ./rdb, script dir, and PATH). build rdb first.')
    return ''


def decode_rdb_with_limiter(rdb_file_name: str, pattern: str, cmd: str):
    threadLimiter.acquire()
    try:
        decode_rdb(rdb_file_name, pattern, cmd)
    finally:
        threadLimiter.release()


# Redis CLUSTER KEYSLOT: CRC16-XMODEM of the hash tag, then & 16383.
def crc16_xmodem(data: bytes) -> int:
    crc = 0
    for b in data:
        crc ^= b << 8
        for _ in range(8):
            if crc & 0x8000:
                crc = ((crc << 1) ^ 0x1021) & 0xffff
            else:
                crc = (crc << 1) & 0xffff
    return crc


def redis_cluster_slot(key: str) -> int:
    s = key
    start = s.find('{')
    if start != -1:
        end = s.find('}', start + 1)
        if end > start + 1:
            s = s[start + 1:end]
    return crc16_xmodem(s.encode('utf-8', errors='surrogateescape')) & 16383


def parse_seg_from_filename(json_path: str):
    """从 json 文件名解析 segStart, segEnd。文件名形如 json.dump.rdb-0-16383-master-127-0-0-1-50001 或 dump.rdb-0-16383-..."""
    name = os.path.basename(json_path)
    m = re.search(r'dump\.rdb-(\d+)-(\d+)', name)
    if not m:
        my_exit(f"cannot parse segStart/segEnd from filename: {json_path}")
    return int(m.group(1)), int(m.group(2))


def check_slot_one(json_path: str, prefix: str = ""):
    """逐行读入 json。文件名 segEnd < 16384 时按 Redis cluster slot 校验 key；
    否则按 Tendis FNV bucket 字段校验。返回越界数量。"""
    seg_start, seg_end = parse_seg_from_filename(json_path)
    use_cluster_slot = seg_end < 16384
    not_in_slot = 0
    total = 0
    skip = 0
    with open(json_path, 'r') as f:
        for line in f:
            line = line.strip()
            if not line or line in ('[', ']'):
                continue
            try:
                obj = json.loads(line.rstrip(','))
                key_type = obj.get('type')  # rdb meta key
                total += 1
                if key_type == '':
                    skip += 1
                    continue
                if use_cluster_slot:
                    key = obj.get('key')
                    if key is None:
                        skip += 1
                        continue
                    slot = redis_cluster_slot(str(key))
                    in_range = seg_start <= slot <= seg_end
                else:
                    bucket = obj.get('bucket')
                    if bucket is None:
                        skip += 1
                        continue
                    in_range = seg_start <= bucket <= seg_end
                if not in_range:
                    if prefix:
                        print(f"{prefix}{line}")
                    else:
                        print(line)
                    not_in_slot += 1
            except json.JSONDecodeError:
                continue
    return not_in_slot, total, skip


def write_keys_file(dir_path: str, json_glob: str = "keys.dump.rdb-*", out_path: str = ""):
    """把 json_glob 匹配的 JSONL 里的 key 字段写到一个文件，每行一个 key。"""
    json_dir = pathlib.Path(dir_path) / "json"
    if not json_dir.is_dir():
        my_exit(f"json dir not found: {json_dir}")
    if not out_path:
        out_path = str(json_dir / "keys.txt")
    files = sorted(p for p in json_dir.glob(json_glob) if p.is_file())
    written = 0
    skip = 0
    with open(out_path, 'w', encoding='utf-8', newline='\n') as out:
        for f in files:
            with open(f, 'r', encoding='utf-8') as fp:
                for line in fp:
                    line = line.strip()
                    if not line or line in ('[', ']'):
                        continue
                    try:
                        obj = json.loads(line.rstrip(','))
                    except json.JSONDecodeError:
                        skip += 1
                        continue
                    if not isinstance(obj, dict) or obj.get('type') == '':
                        skip += 1
                        continue
                    key = obj.get('key')
                    if not isinstance(key, str):
                        skip += 1
                        continue
                    out.write(key)
                    out.write('\n')
                    written += 1
    logger.info(f'wrote {written} keys from {len(files)} files to {out_path}, skip {skip}')
    print(f"keys_file {out_path} files {len(files)} keys {written} skip {skip}")
    return out_path, written, skip


def check_slot_dir(dir_path: str, json_glob: str = "json.dump.rdb-*"):
    """从 dir/json 目录下读入所有匹配的 json 文件，逐文件做 check_slot，最后打印总越界数量。"""
    json_dir = pathlib.Path(dir_path) / "json"
    if not json_dir.is_dir():
        my_exit(f"json dir not found: {json_dir}")
    files = sorted(json_dir.glob(json_glob))
    total = 0
    not_in_slot = 0
    skip = 0
    for f in files:
        if not f.is_file():
            continue
        print(f"check {f.name}")
        n, t, s = check_slot_one(str(f), prefix=f"[{f.name}] ")
        not_in_slot += n
        total += t
        skip += s
    print(f"not_in_slot_total: {not_in_slot} total: {total} skip: {skip}")


def count_output_lines(path: str, cmd: str):
    """返回 (物理行数, 内容行数)。json 的 [ ] 空行不计入内容行。"""
    if not os.path.isfile(path):
        return 0, 0
    physical = 0
    content = 0
    with open(path, 'r') as fp:
        for line in fp:
            physical += 1
            s = line.strip()
            if not s:
                continue
            if cmd == "json" and s in ('[', ']'):
                continue
            content += 1
    return physical, content


def stat_add(retcode, records, rdb_file_name, out_file, lines):
    lock.acquire()
    try:
        global file_num, success_file_num, fail_file_num, record_total, line_total
        file_num += 1
        record_total += records
        line_total += lines
        file_stats.append((rdb_file_name, out_file, lines, records, retcode))
        if retcode == 0:
            success_file_num += 1
        else:
            fail_file_num += 1
        print(f"lines {rdb_file_name} {lines}")
    finally:
        lock.release()


def decode_rdb(rdb_file_path: str, pattern: str, cmd: str):
    start_time = time.time()
    logger.info('start decode_rdb file:{} size:{} cmd:{} pattern:\'{}\''.
                format(rdb_file_path, os.stat(rdb_file_path).st_size, cmd, pattern))
    rdb_file_dir = os.path.dirname(rdb_file_path)
    rdb_file_name = os.path.basename(rdb_file_path)
    out_prefix = "keys" if cmd == "keys" else "json"

    file = os.path.join(rdb_file_dir, "json", f"{out_prefix}.{rdb_file_name}")
    log_file = os.path.join(rdb_file_dir, "json", f"log.{rdb_file_name}")
    p = subprocess.run([rdb_bin, '-c', cmd, '-regex', pattern, '-o', file, rdb_file_path],
                       stdout=subprocess.PIPE, stderr=subprocess.PIPE)

    out = p.stdout.decode('utf-8').rstrip()
    err = p.stderr.decode('utf-8').rstrip()
    if len(err + out) > 0:
        logger.error(f'Error: {err}')
        with open(log_file, 'w') as f:
            f.write(out)
            f.write(err)
    else:
        logger.info(f'File: {file}')
        with open(log_file, 'w') as f:
            f.write(err)

    lines, records = count_output_lines(file, cmd)
    time_cost = time.time() - start_time
    logger.info('end decode_rdb file:{} size:{} cmd:{} pattern:\'{}\' return {} lines {} records {} cost {:.1f} seconds'.
                format(rdb_file_path, os.stat(rdb_file_path).st_size, cmd, pattern,
                       p.returncode, lines, records, time_cost))
    stat_add(p.returncode, records, rdb_file_name, file, lines)
    return p.returncode


class RdbDecode:
    def __init__(self, rdb_dir, pattern: str, rdb_glob: str, thread_num: int, debug: bool, cmd: str):
        self.rdb_dir = rdb_dir
        self.pattern = pattern
        self.rdb_glob = rdb_glob
        self.thread_num = thread_num
        self.debug = debug
        self.cmd = cmd

    def run(self):
        os.makedirs(os.path.join(self.rdb_dir, "json"), exist_ok=True)
        threads = []

        rdb_list = list(pathlib.Path(self.rdb_dir).glob(self.rdb_glob))
        rdb_list.sort()
        print("file_num", len(rdb_list))

        for filepath in rdb_list:
            t = threading.Thread(target=decode_rdb_with_limiter,
                                 args=(str(filepath.absolute()), self.pattern, self.cmd),
                                 daemon=False)
            threads.append(t)

        for t in threads:
            t.start()

        for t in threads:
            t.join()

        logger.info(f'file_num: {file_num} success: {success_file_num} fail: {fail_file_num} '
                    f'record_total: {record_total} line_total: {line_total}')

        print("---- lines per file ----")
        for name, out_file, lines, records, retcode in sorted(file_stats, key=lambda x: x[0]):
            print(f"lines {name} {lines} records {records} rc {retcode} out {os.path.basename(out_file)}")
        print(f"line_total {line_total}")
        print(f"record_total {record_total}")

        if fail_file_num > 0:
            logger.error(f'fail_file_num: {fail_file_num}')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='decode-rdb: batch run rdb on dump.rdb-* files')
    parser.add_argument("--dir", help="dir where include dump.rdb-*")
    parser.add_argument("--pattern", help="pattern to decode")
    parser.add_argument("--thread", help="thread num to run rdb", type=int, default=16)
    parser.add_argument("--rdb-glob", help="rdb glob pattern", default="dump.rdb-*")
    parser.add_argument("--rdb", help="path to rdb binary", default="")
    parser.add_argument("--keys", action="store_true",
                        help="export key metadata list (rdb -c keys, JSONL, no values) and write all key names to json/keys.txt")
    parser.add_argument("--keys-out", default="",
                        help="with --keys, path of the merged key list (one key per line). default: <dir>/json/keys.txt")
    parser.add_argument("--debug", help="debug mode", action="store_true")
    parser.add_argument("--check-slot", action="store_true",
                        help="read json from --dir/json/; if filename segEnd<16384 check Redis cluster slot of key, else check Tendis bucket")
    parser.add_argument("--check-slot-only", action="store_true",
                        help="only run slot check, skip decode")
    args = parser.parse_args()

    if not args.dir or args.dir == "":
        parser.print_help()
        sys.exit(1)

    if not args.pattern or args.pattern == "":
        args.pattern = ".*"

    rdb_bin = resolve_rdb_bin(args.rdb)
    cmd = "keys" if args.keys else "json"
    logger.info(f"args: dir:'{args.dir}',thread: {args.thread},pattern:'{args.pattern}',"
                f"rdb_glob:'{args.rdb_glob}',rdb:'{rdb_bin}',cmd:'{cmd}'")
    threadLimiter = threading.BoundedSemaphore(args.thread)

    if not args.check_slot_only:
        RdbDecode(args.dir, args.pattern, args.rdb_glob, args.thread, args.debug, cmd).run()
        if args.keys:
            write_keys_file(args.dir, out_path=args.keys_out)

    if args.check_slot or args.check_slot_only:
        json_glob = "keys.dump.rdb-*" if args.keys else "json.dump.rdb-*"
        check_slot_dir(args.dir, json_glob=json_glob)
