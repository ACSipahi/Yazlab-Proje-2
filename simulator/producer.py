"""SUMO (TraCI) -> Kafka veri üretici ve eşik tabanlı kapalı çevrim kontrol.

--mode fixed     : sabit zamanlı baseline (ışıklar değişmez)
--mode adaptive  : Spark'ın ClickHouse'a yazdığı pencere ölçümlerine göre
                   eşik tabanlı karar, ışık planı TraCI ile güncellenir

Örnekler:
    py producer.py --config osm.sumocfg --scenario normal --mode fixed --seed 1
    py producer.py --config osm.sumocfg --scenario normal --mode adaptive --seed 1
    py producer.py --config osm.sumocfg --dry-run --metrics-source local   (Kafka'sız deneme)
"""
import argparse
import json
import os
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))

if "SUMO_HOME" in os.environ:
    sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci

from controller.chclient import ClickHouse
from controller.threshold import ThresholdController


def incoming_edges(junction_id):
    """Kavşağa giren yollar (iç yollar hariç)."""
    return [e for e in traci.junction.getIncomingEdges(junction_id)
            if not e.startswith(":")]


def measure(edges):
    """Bir kavşağın giriş yollarından anlık ölçüm alır."""
    queue = 0
    veh_ids = []
    occ = []
    for e in edges:
        queue += traci.edge.getLastStepHaltingNumber(e)   # duran araç sayısı
        veh_ids += traci.edge.getLastStepVehicleIDs(e)
        occ.append(traci.edge.getLastStepOccupancy(e))
    n = len(veh_ids)
    if n:
        waiting = sum(traci.vehicle.getWaitingTime(v) for v in veh_ids) / n
        speed = sum(traci.vehicle.getSpeed(v) for v in veh_ids) / n
    else:
        waiting = 0.0
        speed = 0.0
    return {
        "queue": float(queue),            # araç
        "waiting": round(waiting, 3),     # sn, araç başına ortalama
        "speed": round(speed, 3),         # m/s, ortalama
        "occupancy": round(sum(occ) / len(occ) / 100.0, 4) if occ else 0.0,
        "vehicles": n,
    }


# ---------------------------------------------------------------- sinyal planları
def install_plans(tls_id, cfg):
    """Mevcut programdan, yeşil sürelerini ölçekleyerek plan_low/medium/high üretir.

    plan_medium (ölçek 1.0) mevcut sürelerle SABİT ZAMANLI bir programdır; böylece
    ağdaki ışık tipi actuated olsa bile baseline gerçekten sabit zamanlı olur.
    """
    base = traci.trafficlight.getAllProgramLogics(tls_id)[0]
    for level, p in cfg["plans"].items():
        phases = []
        for ph in base.phases:
            if "y" in ph.state.lower():
                dur = ph.duration                       # sarı süresi değişmez
            else:
                dur = max(cfg["min_green"], round(ph.duration * p["green_scale"]))
            phases.append(traci.trafficlight.Phase(dur, ph.state))
        logic = traci.trafficlight.Logic(f"plan_{level}", 0, 0, phases=phases)
        traci.trafficlight.setProgramLogic(tls_id, logic)
    traci.trafficlight.setProgram(tls_id, "plan_medium")


def phase_edges(tls_id):
    """Her yeşil fazın hangi giriş yollarına yeşil verdiğini bulur."""
    links = traci.trafficlight.getControlledLinks(tls_id)
    base = traci.trafficlight.getAllProgramLogics(tls_id)[0]
    out = {}
    for i, ph in enumerate(base.phases):
        if "y" in ph.state.lower():
            continue
        es = set()
        for idx, ch in enumerate(ph.state):
            if ch in "Gg" and idx < len(links):
                for link in links[idx]:
                    es.add(link[0].rsplit("_", 1)[0])
        out[i] = es
    return out


def build_split_plan(tls_id, level, cfg, pedges, tag):
    """Çevrim süresi seviyeye göre ölçeklenir, yeşil süreler fazların kuyruğuna oranlanır."""
    base = traci.trafficlight.getAllProgramLogics(tls_id)[0]
    green_idx = [i for i, ph in enumerate(base.phases) if "y" not in ph.state.lower()]
    total = sum(base.phases[i].duration for i in green_idx) * cfg["plans"][level]["green_scale"]
    q = {i: 1.0 + sum(traci.edge.getLastStepHaltingNumber(e) for e in pedges.get(i, ()))
         for i in green_idx}
    qsum = sum(q.values())
    phases = []
    for i, ph in enumerate(base.phases):
        if i in q:
            dur = max(cfg["min_green"], round(total * q[i] / qsum))
        else:
            dur = ph.duration
        phases.append(traci.trafficlight.Phase(dur, ph.state))
    name = f"plan_{level}_{tag}"
    cur_prog = traci.trafficlight.getProgram(tls_id)
    cur_phase = traci.trafficlight.getPhase(tls_id)
    cur_switch = traci.trafficlight.getNextSwitch(tls_id)
    traci.trafficlight.setProgramLogic(tls_id, traci.trafficlight.Logic(name, 0, 0, phases=phases))
    # setProgramLogic yeni planı hemen etkinleştirir; çevrim ortasında kesmemek için eskisine dön
    traci.trafficlight.setProgram(tls_id, cur_prog)
    traci.trafficlight.setPhase(tls_id, cur_phase)
    traci.trafficlight.setPhaseDuration(tls_id, max(0.0, cur_switch - traci.simulation.getTime()))
    return name


# ---------------------------------------------------------------- pencere ölçümleri
class LocalWindow:
    """Spark ile aynı hesabı simülasyon içinde yapar (yedek ve Kafka'sız test için)."""

    def __init__(self):
        self.rows = {}

    def add(self, name, m):
        self.rows.setdefault(name, []).append(m)

    def average(self, name):
        rows = self.rows.get(name, [])
        if not rows:
            return {"queue": 0.0, "waiting": 0.0, "speed": 0.0, "occupancy": 0.0}
        return {k: sum(r[k] for r in rows) / len(rows)
                for k in ("queue", "waiting", "speed", "occupancy")}

    def reset(self):
        self.rows = {}


def fetch_from_clickhouse(ch, run_id, name, window_start, last_ts, timeout):
    """Spark'ın o pencere için yazdığı satırı bekler (son mesajı da içermeli)."""
    need = int(last_ts * 1000) - 1
    sql = (f"SELECT queue, waiting, speed, occupancy FROM traffic.metrics FINAL "
           f"WHERE run_id = '{run_id}' AND junction = '{name}' "
           f"AND window_start = {float(window_start)} "
           f"AND toUnixTimestamp64Milli(produced_at) >= {need} LIMIT 1")
    deadline = time.time() + timeout
    while time.time() < deadline:
        rows = ch.select(sql)
        if rows:
            return rows[0]
        time.sleep(0.2)
    return None


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--config", required=True, help=".sumocfg dosyası")
    p.add_argument("--scenario", default="normal", help="senaryo adı")
    p.add_argument("--mode", default="fixed", choices=["fixed", "adaptive"])
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--max-steps", type=int, default=3600)
    p.add_argument("--every", type=int, default=5,
                   help="kaç simülasyon saniyesinde bir ölçüm gönderilsin")
    p.add_argument("--delay", type=float, default=0.0,
                   help="her adımda bekleme (sn), canlı akış görmek için")
    p.add_argument("--bootstrap", default="localhost:9092")
    p.add_argument("--topic", default="traffic-raw")
    p.add_argument("--dry-run", action="store_true",
                   help="Kafka'ya göndermez, ekrana yazar")
    p.add_argument("--controller-config",
                   default=os.path.join(HERE, "..", "config", "controller.json"))
    p.add_argument("--metrics-source", default="clickhouse",
                   choices=["clickhouse", "local"],
                   help="adaptive modda pencere ölçümleri nereden okunsun")
    p.add_argument("--clickhouse-url", default="http://localhost:8123")
    p.add_argument("--tripinfo", default=None, help="tripinfo çıktı dosyası (isteğe bağlı)")
    a = p.parse_args()

    with open(a.controller_config, encoding="utf-8") as f:
        cfg = json.load(f)
    window = cfg["window"]
    run_id = f"{a.scenario}-{a.mode}-{a.seed}"
    adaptive = a.mode == "adaptive"
    use_ch = adaptive and a.metrics_source == "clickhouse"

    producer = None
    if not a.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=a.bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
    ch = ClickHouse(a.clickhouse_url) if (use_ch or not a.dry_run) else None

    cmd = ["sumo", "-c", a.config, "--seed", str(a.seed),
           "--step-length", "1", "--no-step-log", "true", "--no-warnings", "true"]
    if a.tripinfo:
        cmd += ["--tripinfo-output", a.tripinfo, "--device.emissions.probability", "1"]
    traci.start(cmd)

    jinfo = cfg["junctions"]
    edges = {n: incoming_edges(j["junction"]) for n, j in jinfo.items()}
    for j in jinfo.values():
        install_plans(j["tls"], cfg)

    pedges = {n: phase_edges(j["tls"]) for n, j in jinfo.items()}
    ctrl = ThresholdController(cfg, jinfo.keys())
    plan_no = 0
    local = LocalWindow()
    last_ts = {}          # kavşak -> penceredeki son gönderilen mesajın zamanı
    pending = {}          # kavşak -> uygulanmayı bekleyen plan
    active = {n: "medium" for n in jinfo}

    sent = 0
    step = 0
    try:
        while traci.simulation.getMinExpectedNumber() > 0 and step < a.max_steps:
            traci.simulationStep()
            step += 1
            sim_time = traci.simulation.getTime()

            # --- pencere kapandı: karar ver
            if adaptive and step % window == 0:
                rows = []
                for name in jinfo:
                    m = None
                    if use_ch and name in last_ts:
                        m = fetch_from_clickhouse(ch, run_id, name, sim_time - window,
                                                  last_ts[name], cfg["wait_timeout"])
                        if m is None:
                            print(f"UYARI: {run_id} {name} t={sim_time}: ClickHouse'ta "
                                  f"pencere bulunamadı, yerel ölçüm kullanıldı",
                                  file=sys.stderr)
                    if m is None:
                        m = local.average(name)
                    d = ctrl.update(name, m, sim_time)
                    if d.level == "low":
                        if d.changed:
                            pending[name] = "plan_low"
                    else:
                        # medium/high: yeşil süreleri kuyruğa göre her pencerede yeniden dağıt
                        plan_no += 1
                        pending[name] = build_split_plan(jinfo[name]["tls"], d.level, cfg,
                                                         pedges[name], plan_no)
                    # SUMO'da son ölçümün alınmasından kararın verilmesine geçen süre (ms)
                    lat = round((time.time() - last_ts[name]) * 1000) if name in last_ts else 0
                    rows.append({"run_id": run_id, "junction": name, "sim_time": sim_time,
                                 "level": d.level, "old_plan": f"plan_{d.old_level}",
                                 "new_plan": f"plan_{d.level}", "latency_ms": lat})
                    if a.dry_run:
                        print(json.dumps({"decision": rows[-1], "metrics": m,
                                          "raw": d.raw_level}, ensure_ascii=False))
                if ch and not a.dry_run:
                    ch.insert("traffic.decisions", rows)
                local.reset()
                last_ts.clear()

            # --- bekleyen planı temiz bir çevrim başında uygula
            for name, plan in list(pending.items()):
                tls = jinfo[name]["tls"]
                if traci.trafficlight.getPhase(tls) == 0:
                    traci.trafficlight.setProgram(tls, plan)
                    traci.trafficlight.setPhase(tls, 0)
                    active[name] = plan
                    del pending[name]

            # --- ölçüm al ve Kafka'ya gönder
            if step % a.every == 0:
                for name, es in edges.items():
                    m = measure(es)
                    ts = time.time()
                    msg = {"run_id": run_id, "scenario": a.scenario, "mode": a.mode,
                           "seed": a.seed, "junction": name, "sim_time": sim_time,
                           "ts": ts, **m}
                    if producer:
                        producer.send(a.topic, msg)
                    elif not adaptive:
                        print(json.dumps(msg, ensure_ascii=False))
                    local.add(name, m)
                    last_ts[name] = ts
                    sent += 1
                if producer and adaptive:
                    producer.flush()        # karar öncesi mesajlar Kafka'da olsun
            if a.delay:
                time.sleep(a.delay)
    finally:
        traci.close()
        if producer:
            producer.flush()
            producer.close()
    print(f"Bitti: {run_id}, {step} adım, {sent} mesaj.", file=sys.stderr)


if __name__ == "__main__":
    main()
