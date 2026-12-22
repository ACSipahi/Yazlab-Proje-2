CREATE TABLE IF NOT EXISTS traffic.metrics (
    run_id String,
    junction String,
    window_start Float64,
    window_end Float64,
    queue Float64,
    waiting Float64,
    speed Float64,
    occupancy Float64,
    produced_at DateTime64(3),
    processed_at DateTime64(3) DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(processed_at) ORDER BY (run_id, junction, window_start);

CREATE TABLE IF NOT EXISTS traffic.decisions (
    run_id String,
    junction String,
    sim_time Float64,
    level String,
    old_plan String,
    new_plan String,
    latency_ms Float64 DEFAULT 0,
    created_at DateTime64(3) DEFAULT now64(3)
) ENGINE = MergeTree ORDER BY (run_id, junction, sim_time);
