#!/usr/bin/env python3
"""R6 对标实测 harness（issue #127；纯评测/文档，不改产品面）。

同机本地回环端口上跑 信鸽直传(p2pc) / croc / sendme，测：
  - 端到端墙钟耗时（接收方启动 → 完成）
  - 传输阶段耗时（p2pc 从「传输通道建立」到「接收完成」）
  - 落盘首现近似时延（接收目录首次出现新条目，5ms 轮询近似 TTFB）
  - 吞吐（总耗时与传输阶段两种口径）
  - 路径（p2pc via=...；croc/sendme 按配置标注）
  - sha256 校验、p2pc 断点续传（kill 接收方后同码重跑）

用法：
  python3 docs/lab/r6-bench/bench.py --bin-dir /tmp/r6bench/bin \
      --size-mb 128 --reps 3 --out docs/lab/r6-bench/results.json

bin-dir 需含：p2pc / p2pd（go build ./cmd/p2pc ./cmd/p2pd）、croc(v11.7.3)、sendme(v0.37.3)。
仅依赖 Python 3 标准库；本地固定端口：p2pd 22346/22347（中继 MBPS=0 不限速）、
croc relay 19009-19013（--transport relay）。本机不具备跨 NAT/真实弱网条件，
直连率/真实中继抖动不在本 harness 口径内（见 README 的已知缺口）。
"""
import argparse
import datetime
import hashlib
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import time
import urllib.request

P2P_HTTP_PORT = 22346
P2P_RELAY_PORT = 22347
CROC_BASE_PORT = 19009
CROC_RELAY_N = 5


def log(msg):
    print(f"[bench] {msg}", flush=True)


def wait_until(fn, timeout, desc, interval=0.02):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            v = fn()
        except Exception as e:  # noqa: BLE001 - 轮询期异常按未就绪处理
            last = e
            v = None
        if v:
            return v
        time.sleep(interval)
    raise RuntimeError(f"timeout waiting for {desc}: {last}")


def wait_http(url, timeout=10):
    def ok():
        with urllib.request.urlopen(url, timeout=1) as r:
            return r.status == 200
    wait_until(ok, timeout, url)


def wait_port(host, port, timeout=10):
    def ok():
        s = socket.create_connection((host, port), timeout=0.5)
        s.close()
        return True
    wait_until(ok, timeout, f"{host}:{port}")


def read_text(path):
    try:
        with open(path, "r", errors="replace") as f:
            return f.read()
    except FileNotFoundError:
        return ""


def sha256_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while True:
            b = f.read(1 << 20)
            if not b:
                break
            h.update(b)
    return h.hexdigest()


def make_file(path, size_mb):
    h = hashlib.sha256()
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "wb") as f:
        left = size_mb * 1024 * 1024
        while left > 0:
            n = min(left, 1 << 20)
            b = os.urandom(n)
            f.write(b)
            h.update(b)
            left -= n
    return h.hexdigest()


def monitor_first_entry(dirpath, want_names, proc, t0, timeout):
    """轮询接收目录首次出现目标条目（目标文件或 .part；5ms 粒度，近似落盘首现）。"""
    while time.monotonic() - t0 < timeout:
        if proc.poll() is not None:
            return None, []
        try:
            cur = set(os.listdir(dirpath)) & set(want_names)
        except FileNotFoundError:
            cur = set()
        if cur:
            return round((time.monotonic() - t0) * 1000.0, 1), sorted(cur)
        time.sleep(0.005)
    return None, []


def iso_timestamp(line):
    m = re.search(r"time=(\S+)", line)
    if not m:
        return None
    try:
        return datetime.datetime.fromisoformat(m.group(1))
    except ValueError:
        return None


def p2pc_transfer_seconds(log_text):
    """从 p2pc 接收/发送日志提取「传输通道建立 → 接收完成/发送完成」耗时。"""
    start = end = None
    for line in log_text.splitlines():
        t = iso_timestamp(line)
        if t is None:
            continue
        if "传输通道建立" in line:
            start = t
        if "接收完成" in line or "发送完成" in line:
            end = t
    if start and end and end >= start:
        return round((end - start).total_seconds(), 3)
    return None


def p2pc_via(log_text):
    m = re.search(r"传输通道建立 via=(\S+)", log_text)
    return m.group(1) if m else None


def start_p2pd(bin_dir, root):
    env = os.environ.copy()
    env.update({
        "PB_P2P_SERVER_PORT": str(P2P_HTTP_PORT),
        "PB_P2P_RELAY_PORT": str(P2P_RELAY_PORT),
        "PB_P2P_ADMIN_PASSWORD": "benchpw",
        "PB_P2P_RELAY_MBPS_PER_CHANNEL": "0",  # 0=不限速，测吞吐而非限速
        "PB_P2P_RELAY_ENABLED": "true",
    })
    logf = open(os.path.join(root, "p2pd.log"), "wb")
    p = subprocess.Popen([os.path.join(bin_dir, "p2pd")], env=env, stdout=logf, stderr=subprocess.STDOUT)
    try:
        wait_http(f"http://127.0.0.1:{P2P_HTTP_PORT}/health", 10)
    except Exception:
        p.kill()
        raise
    return p, logf


def start_croc_relay(bin_dir, root):
    env = os.environ.copy()
    env["CROC_NO_UPDATE_CHECK"] = "1"
    ports = ",".join(str(CROC_BASE_PORT + i) for i in range(CROC_RELAY_N))
    logf = open(os.path.join(root, "croc-relay.log"), "wb")
    p = subprocess.Popen(
        [os.path.join(bin_dir, "croc"), "relay", "--host", "127.0.0.1", "--ports", ports],
        env=env, stdout=logf, stderr=subprocess.STDOUT,
    )
    try:
        wait_port("127.0.0.1", CROC_BASE_PORT, 10)
    except Exception:
        p.kill()
        raise
    return p, logf


def _result(tool, rep, size_bytes, ok, elapsed_s, first_ms, transfer_s, via, note="", extra=None):
    r = {
        "tool": tool,
        "rep": rep,
        "ok": bool(ok),
        "size_bytes": size_bytes,
        "elapsed_s": round(elapsed_s, 3),
        "transfer_s": transfer_s,
        "first_disk_ms": first_ms,
        "mib_s_total": round((size_bytes / (1024 * 1024)) / elapsed_s, 1) if elapsed_s > 0 else None,
        "mib_s_transfer": round((size_bytes / (1024 * 1024)) / transfer_s, 1)
        if transfer_s and transfer_s > 0 else None,
        "via": via,
        "note": note,
    }
    if extra:
        r.update(extra)
    return r


def run_p2pc(bin_dir, root, testfile, size_bytes, want_sha, rep, timeout=90):
    tag = f"p2pc-{rep}"
    outdir = os.path.join(root, f"out-{tag}")
    keys = os.path.join(root, f"keys-{tag}")
    os.makedirs(outdir)
    os.makedirs(keys)
    p2pc = os.path.join(bin_dir, "p2pc")
    registry = f"http://127.0.0.1:{P2P_HTTP_PORT}"
    send_out = os.path.join(root, f"{tag}-send.out")
    send_err = os.path.join(root, f"{tag}-send.err")
    recv_out = os.path.join(root, f"{tag}-recv.out")
    recv_err = os.path.join(root, f"{tag}-recv.err")
    with open(send_out, "wb") as so, open(send_err, "wb") as se:
        sp = subprocess.Popen(
            [p2pc, "send", testfile, "--registry", registry, "--key", os.path.join(keys, "s.key")],
            stdout=so, stderr=se,
        )
    try:
        code = wait_until(
            lambda: (re.search(r"^口令: (\S+)", read_text(send_out), re.M) or [None, None])[1],
            15, "p2pc code",
        )
        env = os.environ.copy()
        env["PB_P2P_CODE"] = code
        with open(recv_out, "wb") as ro, open(recv_err, "wb") as re_:
            t0 = time.monotonic()
            rp = subprocess.Popen(
                [p2pc, "recv", "-", "--registry", registry, "--out", outdir, "--yes",
                 "--key", os.path.join(keys, "r.key")],
                env=env, stdout=ro, stderr=re_,
            )
            base = os.path.basename(testfile)
            first_ms, _ = monitor_first_entry(outdir, {base, base + ".part"}, rp, t0, timeout)
            rc = rp.wait(timeout=timeout)
            elapsed = time.monotonic() - t0
        try:
            sp.wait(timeout=10)
        except subprocess.TimeoutExpired:
            sp.kill()
            sp.wait()
        rtext = read_text(recv_err)
        via = p2pc_via(rtext)
        tphase = p2pc_transfer_seconds(rtext)
        got = os.path.join(outdir, os.path.basename(testfile))
        ok = rc == 0 and os.path.isfile(got) and sha256_file(got) == want_sha
        return _result("p2pc", rep, size_bytes, ok, elapsed, first_ms, tphase, via)
    finally:
        if sp.poll() is None:
            sp.kill()
            sp.wait()


def parse_croc_code(text):
    m = re.search(r"croc --relay \S+ ([A-Za-z0-9-]+)", text)
    if m:
        return m.group(1)
    m = re.search(r"[?&]code=([A-Za-z0-9-]+)", text)
    return m.group(1) if m else None


def run_croc(bin_dir, root, testfile, size_bytes, want_sha, rep, timeout=60):
    tag = f"croc-{rep}"
    outdir = os.path.join(root, f"out-{tag}")
    os.makedirs(outdir)
    croc = os.path.join(bin_dir, "croc")
    relay = f"127.0.0.1:{CROC_BASE_PORT}"
    send_out = os.path.join(root, f"{tag}-send.out")
    send_err = os.path.join(root, f"{tag}-send.err")
    recv_out = os.path.join(root, f"{tag}-recv.out")
    recv_err = os.path.join(root, f"{tag}-recv.err")
    env = os.environ.copy()
    env["CROC_NO_UPDATE_CHECK"] = "1"
    with open(send_out, "wb") as so, open(send_err, "wb") as se:
        sp = subprocess.Popen(
            [croc, "--relay", relay, "--yes", "--disable-clipboard", "send",
             "--transport", "relay", testfile],
            env=env, stdout=so, stderr=se,
        )
    try:
        code = wait_until(lambda: parse_croc_code(read_text(send_err)), 15, "croc code")
        renv = env.copy()
        renv["CROC_SECRET"] = code
        with open(recv_out, "wb") as ro, open(recv_err, "wb") as re_:
            t0 = time.monotonic()
            rp = subprocess.Popen(
                [croc, "--relay", relay, "--yes", "--disable-clipboard"],
                cwd=outdir, env=renv, stdout=ro, stderr=re_,
            )
            base = os.path.basename(testfile)
            first_ms, _ = monitor_first_entry(outdir, {base}, rp, t0, timeout)
            rc = rp.wait(timeout=timeout)
            elapsed = time.monotonic() - t0
        try:
            sp.wait(timeout=10)
        except subprocess.TimeoutExpired:
            sp.kill()
            sp.wait()
        rtext = read_text(recv_err) + "\n" + read_text(send_err)
        speeds = re.findall(r"(\d+(?:\.\d+)?) (MB|GB)/s", rtext)
        reported = None
        if speeds:
            val, unit = speeds[-1]
            reported = round(float(val) * (1024.0 if unit == "GB" else 1.0), 1)
        got = os.path.join(outdir, os.path.basename(testfile))
        ok = rc == 0 and os.path.isfile(got) and sha256_file(got) == want_sha
        return _result("croc", rep, size_bytes, ok, elapsed, first_ms, None,
                       "relay(local --transport relay)", extra={"reported_mb_s": reported})
    finally:
        if sp.poll() is None:
            sp.kill()
            sp.wait()


def run_sendme(bin_dir, root, testfile, size_bytes, want_sha, rep, timeout=60):
    tag = f"sendme-{rep}"
    outdir = os.path.join(root, f"out-{tag}")
    workdir = os.path.join(root, f"work-{tag}")
    os.makedirs(outdir)
    os.makedirs(workdir)
    sendme = os.path.join(bin_dir, "sendme")
    send_out = os.path.join(root, f"{tag}-send.out")
    send_err = os.path.join(root, f"{tag}-send.err")
    recv_out = os.path.join(root, f"{tag}-recv.out")
    recv_err = os.path.join(root, f"{tag}-recv.err")
    with open(send_out, "wb") as so, open(send_err, "wb") as se:
        sp = subprocess.Popen([sendme, "send", os.path.abspath(testfile)],
                              cwd=workdir, stdout=so, stderr=se)
    try:
        def ticket_from_file():
            for line in read_text(send_out).splitlines():
                if line.startswith("sendme receive "):
                    return line[len("sendme receive "):].strip()
            return None
        ticket = wait_until(ticket_from_file, 15, "sendme ticket")
        with open(recv_out, "wb") as ro, open(recv_err, "wb") as re_:
            t0 = time.monotonic()
            rp = subprocess.Popen([sendme, "receive", ticket], cwd=outdir,
                                  stdout=ro, stderr=re_)
            base = os.path.basename(testfile)
            first_ms, _ = monitor_first_entry(outdir, {base}, rp, t0, timeout)
            rc = rp.wait(timeout=timeout)
            elapsed = time.monotonic() - t0
        try:
            sp.wait(timeout=5)
        except subprocess.TimeoutExpired:
            sp.kill()
            sp.wait()
        got = os.path.join(outdir, os.path.basename(testfile))
        ok = rc == 0 and os.path.isfile(got) and sha256_file(got) == want_sha
        return _result("sendme", rep, size_bytes, ok, elapsed, first_ms, None,
                       "iroh(default ticket: relay+addresses)")
    finally:
        if sp.poll() is None:
            sp.kill()
            sp.wait()


def run_p2pc_resume(bin_dir, root, testfile, size_bytes, want_sha, timeout=90):
    """p2pc 断点续传：首跑 128MiB 传输中 kill -9 接收方，再同码同钥重跑。"""
    tag = "p2pc-resume"
    outdir = os.path.join(root, f"out-{tag}")
    keys = os.path.join(root, f"keys-{tag}")
    os.makedirs(outdir)
    os.makedirs(keys)
    p2pc = os.path.join(bin_dir, "p2pc")
    registry = f"http://127.0.0.1:{P2P_HTTP_PORT}"
    code = "BENCH-RES-001"
    part = os.path.join(outdir, os.path.basename(testfile) + ".part")
    send_out = os.path.join(root, f"{tag}-1-send.out")
    send_err = os.path.join(root, f"{tag}-1-send.err")
    recv_out = os.path.join(root, f"{tag}-1-recv.out")
    recv_err = os.path.join(root, f"{tag}-1-recv.err")
    with open(send_out, "wb") as so, open(send_err, "wb") as se:
        sp = subprocess.Popen(
            [p2pc, "send", testfile, "--registry", registry, "--code", code,
             "--key", os.path.join(keys, "s.key")],
            stdout=so, stderr=se,
        )
    killed_at = None
    time.sleep(0.2)
    env = os.environ.copy()
    env["PB_P2P_CODE"] = code
    with open(recv_out, "wb") as ro, open(recv_err, "wb") as re_:
        rp = subprocess.Popen(
            [p2pc, "recv", "-", "--registry", registry, "--out", outdir, "--yes",
             "--key", os.path.join(keys, "r.key")],
            env=env, stdout=ro, stderr=re_,
        )
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if rp.poll() is not None:
                break
            if os.path.exists(part):
                try:
                    sz = os.path.getsize(part)
                except OSError:
                    sz = 0
                if sz >= 16 * 1024 * 1024:
                    rp.kill()
                    killed_at = sz
                    break
            time.sleep(0.002)
        rp.wait()
    try:
        sp.wait(timeout=8)
    except subprocess.TimeoutExpired:
        sp.kill()
        sp.wait()
    if killed_at is None:
        return {"tool": "p2pc-resume", "ok": False, "note": "未能在传输中段截杀（文件过小/过快）"}

    send_out2 = os.path.join(root, f"{tag}-2-send.out")
    send_err2 = os.path.join(root, f"{tag}-2-send.err")
    recv_out2 = os.path.join(root, f"{tag}-2-recv.out")
    recv_err2 = os.path.join(root, f"{tag}-2-recv.err")
    with open(send_out2, "wb") as so, open(send_err2, "wb") as se:
        sp2 = subprocess.Popen(
            [p2pc, "send", testfile, "--registry", registry, "--code", code,
             "--key", os.path.join(keys, "s.key")],
            stdout=so, stderr=se,
        )
    try:
        time.sleep(0.2)
        with open(recv_out2, "wb") as ro, open(recv_err2, "wb") as re_:
            t0 = time.monotonic()
            rp2 = subprocess.Popen(
                [p2pc, "recv", "-", "--registry", registry, "--out", outdir, "--yes",
                 "--key", os.path.join(keys, "r.key")],
                env=env, stdout=ro, stderr=re_,
            )
            rc = rp2.wait(timeout=timeout)
            elapsed = time.monotonic() - t0
        try:
            sp2.wait(timeout=10)
        except subprocess.TimeoutExpired:
            sp2.kill()
            sp2.wait()
        rtext = read_text(recv_err2)
        tphase = p2pc_transfer_seconds(rtext)
        got = os.path.join(outdir, os.path.basename(testfile))
        ok = rc == 0 and os.path.isfile(got) and sha256_file(got) == want_sha and not os.path.exists(part)
        return {
            "tool": "p2pc-resume",
            "ok": ok,
            "killed_part_bytes": killed_at,
            "remaining_bytes": size_bytes - killed_at,
            "elapsed_s": round(elapsed, 3),
            "transfer_s": tphase,
            "mib_s_transfer_remaining": round(((size_bytes - killed_at) / (1024 * 1024)) / tphase, 1)
            if tphase else None,
            "sha256_ok": ok,
            "part_cleaned": not os.path.exists(part),
        }
    finally:
        if sp2.poll() is None:
            sp2.kill()
            sp2.wait()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin-dir", required=True, help="含 p2pc/p2pd/croc/sendme 的目录")
    ap.add_argument("--size-mb", type=int, default=128)
    ap.add_argument("--reps", type=int, default=3)
    ap.add_argument("--out", required=True, help="结果 JSON 路径")
    ap.add_argument("--no-resume", action="store_true")
    ap.add_argument("--keep", action="store_true", help="保留临时工作目录")
    args = ap.parse_args()

    bin_dir = os.path.abspath(args.bin_dir)
    for name in ("p2pc", "p2pd", "croc", "sendme"):
        if not os.path.isfile(os.path.join(bin_dir, name)):
            sys.exit(f"缺少二进制: {os.path.join(bin_dir, name)}")

    root = os.path.join("/tmp", f"r6bench-run-{int(time.time())}")
    os.makedirs(root)
    log(f"workdir={root}")
    testfile = os.path.join(root, "src", f"blob-{args.size_mb}m.bin")
    log(f"generating {args.size_mb} MiB random file...")
    want_sha = make_file(testfile, args.size_mb)
    size_bytes = os.path.getsize(testfile)

    p2pd = croc_relay = None
    results = []
    try:
        log("starting local p2pd (relay MBPS=0)...")
        p2pd, _ = start_p2pd(bin_dir, root)
        log("starting local croc relay...")
        croc_relay, _ = start_croc_relay(bin_dir, root)

        for rep in range(1, args.reps + 1):
            for name, fn in (("p2pc", run_p2pc), ("croc", run_croc), ("sendme", run_sendme)):
                log(f"rep {rep}/{args.reps}: {name}")
                try:
                    r = fn(bin_dir, root, testfile, size_bytes, want_sha, rep)
                except Exception as e:  # noqa: BLE001
                    r = _result(name, rep, size_bytes, False, 0, None, None, None, note=f"ERROR: {e}")
                log(f"  -> ok={r['ok']} elapsed={r['elapsed_s']}s transfer={r['transfer_s']}s via={r['via']}")
                results.append(r)

        if not args.no_resume:
            log("p2pc resume test (kill mid-transfer then rerun same code)...")
            try:
                rr = run_p2pc_resume(bin_dir, root, testfile, size_bytes, want_sha)
            except Exception as e:  # noqa: BLE001
                rr = {"tool": "p2pc-resume", "ok": False, "note": f"ERROR: {e}"}
            log(f"  -> {rr}")
            results.append(rr)
    finally:
        for p in (p2pd, croc_relay):
            if p is not None and p.poll() is None:
                p.kill()
                p.wait()
        if not args.keep:
            shutil.rmtree(root, ignore_errors=True)

    payload = {
        "generated_at": datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "harness": "docs/lab/r6-bench/bench.py",
        "size_mb": args.size_mb,
        "reps": args.reps,
        "environment": {
            "platform": sys.platform,
            "note": "同机回环端口：p2pd 22346/22347(MBPS=0) + croc relay 19009-19013；非跨 NAT/弱网环境",
        },
        "results": results,
    }
    os.makedirs(os.path.dirname(os.path.abspath(args.out)) or ".", exist_ok=True)
    with open(args.out, "w") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    log(f"wrote {args.out}")
    print(json.dumps(results, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
