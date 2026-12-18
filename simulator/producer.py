"""SUMO (TraCI) -> Kafka veri üretici.

Her kavşak için belirli aralıklarla kuyruk, bekleme, hız ve doluluk
ölçer, JSON olarak Kafka'daki 'traffic-raw' konusuna gönderir.

Örnek:
    py producer.py --config osm.sumocfg --scenario normal --seed 1
    py producer.py --config osm.sumocfg --dry-run        (Kafka'sız deneme)
"""
import argparse
import json
import os
import sys
import time

if "SUMO_HOME" in os.environ:
    sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))

import traci

# Kavşak adı -> SUMO kavşak kimliği.
# C ışıklı yapılınca ve gerekirse birleştirilince buraya eklenecek.
JUNCTIONS = {
    "A": "junction_A",
    "B": "junction_B",
    # "C": "junction_C",
}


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


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--config", required=True, help=".sumocfg dosyası")
    p.add_argument("--scenario", default="normal", help="senaryo adı")
    p.add_argument("--mode", default="fixed", help="fixed veya adaptive")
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
    a = p.parse_args()

    run_id = f"{a.scenario}-{a.mode}-{a.seed}"

    producer = None
    if not a.dry_run:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=a.bootstrap,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    traci.start(["sumo", "-c", a.config, "--seed", str(a.seed),
                 "--step-length", "1", "--no-step-log", "true",
                 "--no-warnings", "true"])
    edges = {name: incoming_edges(jid) for name, jid in JUNCTIONS.items()}

    sent = 0
    step = 0
    try:
        while traci.simulation.getMinExpectedNumber() > 0 and step < a.max_steps:
            traci.simulationStep()
            step += 1
            if step % a.every == 0:
                sim_time = traci.simulation.getTime()
                for name, es in edges.items():
                    msg = {
                        "run_id": run_id,
                        "scenario": a.scenario,
                        "mode": a.mode,
                        "seed": a.seed,
                        "junction": name,
                        "sim_time": sim_time,
                        "ts": time.time(),          # gönderim anı (gecikme ölçümü için)
                        **measure(es),
                    }
                    if producer:
                        producer.send(a.topic, msg)
                    else:
                        print(json.dumps(msg, ensure_ascii=False))
                    sent += 1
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