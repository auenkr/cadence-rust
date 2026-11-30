#!/usr/bin/env python3
"""Per-workflow queue-v2 load counters, Go vs Rust, per measurement window.
Usage: fix-c1-root-cause-analysis.py <paired-benchmark dir> [...]
Reads services-RR-ARM.log (DTRACE queuev2 load/loaded lines, CADENCE_TRACE_DECISION=1),
measurement-RR-ARM-cN.start/.end, result-RR-ARM-cN.json and mysqlq-RR-ARM-cN.log."""
import collections, datetime, glob, json, os, re, sys

TS = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d+)Z")
def ts(s):
    m = TS.search(s)
    if not m: return None
    a, frac = m.group(1).split(".")
    return datetime.datetime.fromisoformat(a).replace(tzinfo=datetime.timezone.utc).timestamp() + float("0." + frac)

def parse(d):
    rows = collections.defaultdict(lambda: collections.Counter())
    for start in glob.glob(f"{d}/measurement-*-c*.start"):
        rep, arm, conc = re.search(r"measurement-(\d+)-(\w+)-c(\d+)\.start", start).groups()
        t0 = ts(open(start).read()); t1 = ts(open(start[:-6] + ".end").read())
        res = json.load(open(f"{d}/result-{rep}-{arm}-c{conc}.json"))
        k = (arm, int(conc)); c = rows[k]
        c["wf"] += res["successful"]
        lat = sorted(res["successful_latency_samples_ms"]) if res.get("successful_latency_samples_ms") else []
        c["_lat"] = c.get("_lat", 0)  # placeholder
        for line in open(f"{d}/services-{rep}-{arm}.log", errors="replace"):
            if "DTRACE queuev2 load" not in line: continue
            t = ts(line)
            if t is None or t < t0 or t > t1: continue
            q = "transfer" if "transfer" in line else ("timer" if "timer" in line else "other")
            if "queuev2 loaded" in line:
                n = int(re.search(r'"?tasks"?[=:](\d+)', line).group(1))
                c[q + "_loads"] += 1; c[q + "_tasks"] += n
                if n == 0: c[q + "_empty"] += 1
                if re.search(r'"?has_more"?[=:]true', line): c[q + "_hasmore"] += 1
                tm = re.search(r"trig=(\d+)", line)
                if tm: c[f"{q}_trig{tm.group(1)}"] += 1
            else:
                w = float(re.search(r'"?wait_ms"?[=:]([\d.]+)', line).group(1))
                c[q + "_permits"] += 1
                if w > 1: c[q + "_waited"] += 1
        mq = f"{d}/mysqlq-{rep}-{arm}-c{conc}.log"
        if os.path.exists(mq):
            for line in open(mq):
                p = line.split()
                if len(p) == 2 and p[0].startswith(("Com_", "Questions", "Bytes")): c["db_" + p[0]] += int(p[1])
    return rows

def main():
    tot = collections.defaultdict(collections.Counter)
    for d in sys.argv[1:]:
        for k, c in parse(d).items(): tot[k].update(c)
    keys = ["transfer_permits", "transfer_waited", "transfer_loads", "transfer_empty", "transfer_tasks", "transfer_hasmore",
            "timer_permits", "timer_waited", "timer_loads", "timer_empty", "timer_tasks",
            "db_Com_select", "db_Com_insert", "db_Com_update", "db_Com_commit", "db_Questions", "db_Bytes_sent"]
    print("| arm | conc | wf | " + " | ".join(k.replace("transfer_", "xfer_") + "/wf" for k in keys) + " | xfer waited% | tasks/load |")
    print("|" + "--|" * (len(keys) + 5))
    for (arm, conc) in sorted(tot, key=lambda k: (k[1], k[0])):
        c = tot[(arm, conc)]; wf = max(c["wf"], 1)
        cells = [f"{c[k]/wf:.3f}" if not k.startswith("db_B") else f"{c[k]/wf:.0f}" for k in keys]
        wp = 100 * c["transfer_waited"] / max(c["transfer_permits"], 1)
        tpl = c["transfer_tasks"] / max(c["transfer_loads"], 1)
        print(f"| {arm} | {conc} | {c['wf']} | " + " | ".join(cells) + f" | {wp:.1f} | {tpl:.2f} |")
    trig = {k: {t: v for t, v in c.items() if "trig" in t} for k, c in tot.items()}
    print("\nRust trigger bits (per window):", json.dumps({f"{a}-c{n}": v for (a, n), v in trig.items() if v}))

main()
