
from dataclasses import dataclass

LEVELS = ["low", "medium", "high"]
RANK = {name: i for i, name in enumerate(LEVELS)}


@dataclass
class Decision:
    junction: str
    sim_time: float
    level: str          # karar sonrası aktif seviye
    old_level: str
    changed: bool
    raw_level: str      # bu pencerenin tek başına işaret ettiği seviye


class ThresholdController:
    def __init__(self, cfg, junctions, start_level="medium"):
        self.cfg = cfg
        self.state = {j: {"level": start_level, "last_change": float("-inf"),
                          "pending": None, "count": 0} for j in junctions}

    def _level_for(self, m, scale):
        t = self.cfg["thresholds"]
        for name in ("high", "medium"):
            if (m["queue"] >= t[name]["queue"] * scale
                    or m["waiting"] >= t[name]["waiting"] * scale):
                return name
        return "low"

    def update(self, junction, m, sim_time):
        st = self.state[junction]
        cur = st["level"]
        up = self._level_for(m, 1.0)
        stay = self._level_for(m, self.cfg["hysteresis"])
        if RANK[up] > RANK[cur]:
            cand = up                      # yükselme: normal eşik
        elif RANK[stay] < RANK[cur]:
            cand = stay                    # düşme: histerezisli (düşük) eşik
        else:
            cand = cur

        changed = False
        if cand != cur:
            if st["pending"] == cand:
                st["count"] += 1
            else:
                st["pending"], st["count"] = cand, 1
            if (st["count"] >= self.cfg["consecutive"]
                    and sim_time - st["last_change"] >= self.cfg["min_hold"]):
                st["level"] = cand
                st["last_change"] = sim_time
                st["pending"], st["count"] = None, 0
                changed = True
        else:
            st["pending"], st["count"] = None, 0
        return Decision(junction, sim_time, st["level"], cur, changed, up)