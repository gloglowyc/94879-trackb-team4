"""B1: sample featurizer_group CURRENT-OFFSET / LOG-END-OFFSET / LAG repeatedly
using the official kafka-consumer-groups.sh tool (as documented in CHALLENGE_SUPPORT.md).

Writes a parsed CSV plus every raw tool output. Stops when the whole workload has
arrived (LOG-END-OFFSET >= --expected_end) and LAG has been 0 for 2 samples in a row,
or after --max_seconds.
"""
import argparse
import csv
import subprocess
import time

CMD = ["docker", "compose", "-f", "docker/compose.yaml", "exec", "-T", "broker",
       "/opt/kafka/bin/kafka-consumer-groups.sh", "--bootstrap-server", "localhost:9092",
       "--describe", "--group", "featurizer_group"]


def parse(output, topic):
    """Sum CURRENT-OFFSET, LOG-END-OFFSET, LAG over partitions of `topic`."""
    header = None
    cur = end = lag = 0
    found = False
    for line in output.splitlines():
        parts = line.split()
        if not parts:
            continue
        if parts[0] == "GROUP" and "LAG" in parts:
            header = parts
            continue
        if header and len(parts) >= len(header) - 3 and parts[1] == topic:
            row = dict(zip(header, parts))
            found = True
            to_int = lambda v: int(v) if v.lstrip("-").isdigit() else None
            c, e, l = to_int(row.get("CURRENT-OFFSET", "-")), to_int(row.get("LOG-END-OFFSET", "-")), to_int(row.get("LAG", "-"))
            if c is None or e is None or l is None:
                return None
            cur, end, lag = cur + c, end + e, lag + l
    return (cur, end, lag) if found else None


def cpu_of(pid):
    if not pid:
        return ""
    try:
        return subprocess.run(["ps", "-p", str(pid), "-o", "%cpu="], capture_output=True,
                              text=True, timeout=5).stdout.strip()
    except Exception:
        return ""


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--raw", required=True)
    ap.add_argument("--topic", default="ticks.raw")
    ap.add_argument("--expected_end", type=int, required=True)
    ap.add_argument("--interval", type=float, default=2.0)
    ap.add_argument("--max_seconds", type=float, default=1200)
    ap.add_argument("--pid", type=int, default=None, help="featurizer PID, to record its CPU%%")
    a = ap.parse_args()

    t_start = time.time()
    zero_streak = 0
    with open(a.out, "w", newline="") as f, open(a.raw, "w") as raw:
        w = csv.writer(f)
        w.writerow(["unix_time", "current_offset", "log_end_offset", "lag", "featurizer_cpu_pct"])
        while time.time() - t_start < a.max_seconds:
            t = time.time()
            res = subprocess.run(CMD, capture_output=True, text=True)
            out = res.stdout + res.stderr
            raw.write(f"===== {time.strftime('%H:%M:%S', time.localtime(t))} (unix {t:.3f}) =====\n{out}\n")
            raw.flush()
            parsed = parse(out, a.topic)
            cpu = cpu_of(a.pid)
            if parsed:
                cur, end, lag = parsed
                w.writerow([f"{t:.3f}", cur, end, lag, cpu])
                print(f"[sampler] t+{t - t_start:6.1f}s  CURRENT={cur:6d}  LOG-END={end:6d}  LAG={lag:6d}  cpu={cpu}%")
                zero_streak = zero_streak + 1 if (lag == 0 and end >= a.expected_end) else 0
                if zero_streak >= 2:
                    print("[sampler] workload fully arrived and drained (LAG=0 twice). done.")
                    break
            else:
                w.writerow([f"{t:.3f}", "", "", "", cpu])
                print(f"[sampler] t+{t - t_start:6.1f}s  (group/offsets not available yet)")
            f.flush()
            time.sleep(a.interval)


if __name__ == "__main__":
    main()
