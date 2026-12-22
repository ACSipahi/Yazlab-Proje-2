"""Tüm deneyleri sırayla koşturur ve results/summary.csv dosyasına yazar.

3 senaryo x 2 yöntem (sabit / adaptif) x 3 seed = 18 koşu.

Kullanım (Yazlab-Proje-2 klasöründen):
    py experiments\\run_experiments.py                 # hepsi
    py experiments\\run_experiments.py --only fixed    # sadece sabit zamanlı (hızlı, Spark gerekmez)
    py experiments\\run_experiments.py --seeds 1       # tek seed (deneme)
"""
import argparse
import csv
import os
import re
import subprocess
import sys
import time
import xml.etree.ElementTree as ET

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))

# Senaryo adı -> harita klasörü (SUMO\ altında). Arkadaşın haritayı güncelleyince burayı değiştir.
SCENARIOS = {
    "normal": "2026-12-10-20-12-47",
    "yanyol": "2026-12-10-20-01-16",
    "serit":  "2026-12-10-20-14-21",
}
MODES = ["fixed", "adaptive"]
FIELDS = ["scenario", "mode", "seed", "vehicles", "avg_waiting_s", "avg_travel_s",
          "avg_speed_ms", "stops_per_veh", "co2_g_per_veh", "avg_queue", "latency_ms",
          "decision_latency_ms", "continuity", "msgs_per_s", "wall_s"]


def summarize(tripinfo):
    trips = list(ET.parse(tripinfo).getroot().iter("tripinfo"))
    n = len(trips)
    if not n:
        return {"vehicles": 0}
    f = lambda k: sum(float(t.get(k)) for t in trips) / n
    speed = sum(float(t.get("routeLength")) / max(float(t.get("duration")), 1) for t in trips) / n
    co2 = sum(float(t.find("emissions").get("CO2_abs")) for t in trips if t.find("emissions") is not None) / n
    return {"vehicles": n,
            "avg_waiting_s": round(f("waitingTime"), 2),
            "avg_travel_s": round(f("duration"), 2),
            "avg_speed_ms": round(speed, 2),
            "stops_per_veh": round(f("waitingCount"), 2),
            "co2_g_per_veh": round(co2 / 1000.0, 1)}   # mg -> g


def clickhouse_stats(run_id, max_steps):
    """Kuyruk, gecikmeler ve veri akışı sürekliliği (ClickHouse yoksa boş döner)."""
    try:
        sys.path.insert(0, ROOT)
        import json as _json
        from controller.chclient import ClickHouse
        ch = ClickHouse()
        with open(os.path.join(ROOT, "config", "controller.json"), encoding="utf-8") as f:
            cfg = _json.load(f)
        expected = (max_steps // cfg["window"]) * len(cfg["junctions"])
        r = ch.select(
            f"SELECT avg(queue) AS q, avg(toUnixTimestamp64Milli(processed_at) - "
            f"toUnixTimestamp64Milli(produced_at)) AS lat, count() AS n FROM traffic.metrics FINAL "
            f"WHERE run_id = '{run_id}' AND window_start < {max_steps}")
        out = {"avg_queue": round(r[0]["q"], 3), "latency_ms": round(r[0]["lat"]),
               "continuity": round(min(1.0, int(r[0]["n"]) / expected), 3)}
        d = ch.select(f"SELECT avg(latency_ms) AS l FROM traffic.decisions WHERE run_id = '{run_id}'")
        if d and d[0]["l"] is not None:
            out["decision_latency_ms"] = round(d[0]["l"])
        return out
    except Exception:
        return {}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seeds", default="1,2,3")
    ap.add_argument("--only", choices=MODES)
    ap.add_argument("--scenarios", default=",".join(SCENARIOS))
    ap.add_argument("--max-steps", type=int, default=3600)
    ap.add_argument("--local", action="store_true",
                    help="Kafka/ClickHouse olmadan dene (sadece test için)")
    a = ap.parse_args()

    out_dir = os.path.join(ROOT, "results")
    os.makedirs(os.path.join(out_dir, "raw"), exist_ok=True)
    csv_path = os.path.join(out_dir, "summary.csv")
    new = not os.path.exists(csv_path)
    with open(csv_path, "a", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, FIELDS)
        if new:
            w.writeheader()
        for sc in a.scenarios.split(","):
            for mode in ([a.only] if a.only else MODES):
                for seed in [int(x) for x in a.seeds.split(",")]:
                    run_id = f"{sc}-{mode}-{seed}"
                    trip = os.path.join(out_dir, "raw", f"{run_id}.tripinfo.xml")
                    cmd = [sys.executable, os.path.join(ROOT, "simulator", "producer.py"),
                           "--config", "osm.sumocfg", "--scenario", sc, "--mode", mode,
                           "--seed", str(seed), "--max-steps", str(a.max_steps),
                           "--tripinfo", trip]
                    if a.local:
                        cmd += ["--dry-run", "--metrics-source", "local"]
                    print(f"[{time.strftime('%H:%M:%S')}] {run_id} başladı", flush=True)
                    t0 = time.time()
                    r = subprocess.run(cmd, cwd=os.path.join(ROOT, "SUMO", SCENARIOS[sc]),
                                       stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
                    if r.returncode != 0 or not os.path.exists(trip):
                        print("  HATA:", r.stderr[-400:], flush=True)
                        continue
                    row = {"scenario": sc, "mode": mode, "seed": seed,
                           "wall_s": round(time.time() - t0), **summarize(trip)}
                    m = re.search(r"(\d+) mesaj", r.stderr or "")
                    if m:
                        row["msgs_per_s"] = round(int(m.group(1)) / max(row["wall_s"], 1), 1)
                    if not a.local:
                        row.update(clickhouse_stats(run_id, a.max_steps))
                    w.writerow(row)
                    fh.flush()
                    print(f"  bitti: {row.get('vehicles')} araç, "
                          f"bekleme {row.get('avg_waiting_s')} sn, {row['wall_s']} sn sürdü", flush=True)
    print("Sonuçlar:", csv_path)


if __name__ == "__main__":
    main()
