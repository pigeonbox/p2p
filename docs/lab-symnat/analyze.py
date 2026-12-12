#!/usr/bin/env python3
# p2p 对称 NAT 复测分析：TTFB / S1 窗口 / 直连率（判据全部取自 slog 日志时间戳）
import json, re, sys, os, glob, statistics
from datetime import datetime

def ts(line):
    m = re.search(r"time=(\S+)", line)
    if not m: return None
    m2 = re.match(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})\.(\d+)(.*)", m.group(1))
    if not m2: return None
    return datetime.fromisoformat(m2.group(1) + "." + (m2.group(2)+"000000")[:6] + m2.group(3))

def lines_of(log):
    try: return open(log, encoding="utf-8", errors="replace").read().split("\n")
    except OSError: return []

def first(lines, needle, need_elapsed=False):
    for l in lines:
        if needle in l:
            if need_elapsed:
                m = re.search(r"elapsed=([0-9.]+)(m?s)", l)
                if not m: return (ts(l), None)
                return (ts(l), float(m.group(1)) * (60 if m.group(2)=="m" else 1))
            return (ts(l), None)
    return (None, None)

def via_of(lines):
    for l in lines:
        if "传输通道建立" in l:
            m = re.search(r"via=(\S+)", l)
            return m.group(1) if m else "?"
    return None

rows = []
for d in sorted(glob.glob(sys.argv[1] + "/*/result.json")):
    r = json.load(open(d)); base = os.path.dirname(d)
    sl = lines_of(base + "/send.log"); rl = lines_of(base + "/recv.log")
    rec = dict(r)
    rec["t_attach"] = first(sl, "开始 PAKE")[0]
    rec["t_listen_ready"] = first(sl, "quic 监听就绪")[0]
    rec["t_s1_end"] = first(sl, "发送侧对称兜底未接到对端拨入")[0]
    rec["t_fallback"] = first(sl, "会话回退中继")[0]
    rec["via_s"] = via_of(sl); rec["via_r"] = via_of(rl)
    pf_t, pf_el = first(sl, "打洞失败", True)
    ps_t, ps_el = first(sl, "打洞成功", True)
    rec["punch_ok"] = ps_t is not None
    rec["punch_start"] = (pf_t or ps_t)
    el = pf_el if pf_t is not None else ps_el
    rec["punch_elapsed_s"] = round(el, 3) if el is not None else None
    # 接收侧首条进度（got≥1MB）= 首字节代理；接收完成 = 全量落盘
    rec["t_first_progress"] = first(rl, "传输进度")[0]
    rec["t_recv_done"] = first(rl, "接收完成")[0]
    rec["t_send_done"] = first(sl, "发送完成")[0]
    def dt(a, b):
        if rec.get(a) and rec.get(b): return round((rec[b]-rec[a]).total_seconds(), 3)
        return None
    t_code = None
    try: t_code = float(r.get("t_code"))
    except Exception: pass
    rec["ttfb_code"] = None
    if t_code and rec["t_first_progress"]:
        rec["ttfb_code"] = round((rec["t_first_progress"].timestamp() - t_code), 3)
    rec["complete_code"] = None
    if t_code and rec["t_recv_done"]:
        rec["complete_code"] = round((rec["t_recv_done"].timestamp() - t_code), 3)
    rec["s1_window"] = dt("t_listen_ready", "t_s1_end")
    rec["punch_to_fallback"] = dt("punch_start", "t_fallback")
    rec["attach_to_fallback"] = dt("t_attach", "t_fallback")
    rows.append(rec)

def s(v): return "-" if v is None else str(v)
hdr = "%-15s %-6s %-6s %-18s %-8s %-9s %-9s %-9s %-8s" % ("tag","variant","punch","via_sender","ttfb1st","complete","s1_win","punch→fb","direct")
print(hdr); print("-"*len(hdr))
for r in rows:
    print("%-15s %-6s %-6s %-18s %-8s %-9s %-9s %-9s %-8s" % (
        r["tag"], r["variant"], ("ok" if r["punch_ok"] else "fail"), s(r.get("via_s")),
        s(r.get("ttfb_code")), s(r.get("complete_code")), s(r.get("s1_window")),
        s(r.get("punch_to_fallback")),
        "yes" if (r.get("via_s") or "").startswith("quic-direct") else "no"))

def agg(pred, label):
    v = [r for r in rows if pred(r)]
    if not v: return
    f = lambda k: [r[k] for r in v if r.get(k) is not None]
    ttfb = f("ttfb_code"); comp = f("complete_code")
    print("\n%s  n=%d" % (label, len(v)))
    if ttfb: print("  TTFB(口令→接收侧首条进度/≥1MB): mean=%.3f  min=%.3f  max=%.3f" % (statistics.mean(ttfb), min(ttfb), max(ttfb)))
    if comp: print("  端到端(口令→接收完成)          : mean=%.3f  min=%.3f  max=%.3f" % (statistics.mean(comp), min(comp), max(comp)))
    sw = sorted(set(f("s1_window")))
    if sw: print("  S1 监听窗口(发送侧实测)          : %s" % sw)
    pf = f("punch_to_fallback")
    if pf: print("  打洞→落中继(发送侧)              : mean=%.3f" % statistics.mean(pf))
    print("  直连率                           : %d/%d（via=quic-direct）" % (sum(1 for r in v if (r.get("via_s") or "").startswith("quic-direct")), len(v)))

agg(lambda r: r["tag"].startswith("clean-base"), "对称NAT · 基线 v0.15.0（无 S1）")
agg(lambda r: r["tag"].startswith("clean-s1"), "对称NAT · S1 v0.16.0")
agg(lambda r: r["tag"].startswith("clean-ctrl"), "无NAT 对照组（直连可达）")
agg(lambda r: r["tag"].startswith("official-s1"), "对称NAT · 官方 p2pc v0.16.0（Release 资产）")
agg(lambda r: r["tag"].startswith("official-ctrl"), "无NAT 对照 · 官方 p2pc")

def jdefault(o): return o.isoformat() if hasattr(o,"isoformat") else str(o)
json.dump(rows, open(sys.argv[1] + "/summary.json","w"), ensure_ascii=False, indent=1, default=jdefault)
