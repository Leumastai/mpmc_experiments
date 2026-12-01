
#!/usr/bin/env python3
"""Generate deterministic NDJSON telemetry test fixtures with ~1.5% poison lines."""

import argparse
import json
import random
from pathlib import Path

SERVICES = ["auth", "ingestor", "router", "billing", "worker"]
LEVELS = ["INFO", "INFO", "INFO", "WARN", "ERROR"]
MESSAGES = [
    "batch processed",
    "connection pool checkout",
    "retry scheduled",
    "schema check passed",
    "downstream timeout warning",
]


def make_valid_record(rng: random.Random, seq: int, base_ts_ms: int, burst: bool) -> str:
    service = rng.choice(SERVICES)
    level = "WARN" if (burst and rng.random() < 0.35) else rng.choice(LEVELS)
    latency_ms = round(
        rng.uniform(45.0, 420.0) if burst else rng.uniform(1.2, 85.0), 2
    )
    payload_bytes = rng.randint(256, 16384 if burst else 4096)
    record = {
        "seq": seq,
        "ts_ms": base_ts_ms + seq * 5,
        "service": service,
        "level": level,
        "latency_ms": latency_ms,
        "bytes": payload_bytes,
        "msg": rng.choice(MESSAGES),
    }
    return json.dumps(record, separators=(",", ":"))


def make_poison_record(rng: random.Random, seq: int, base_ts_ms: int) -> str:
    """Produce realistic malformed/poison lines (~1.5% of total output)."""
    mode = rng.randrange(5)
    ts = base_ts_ms + seq * 5
    if mode == 0:
        # Truncated JSON
        return f'{{"seq":{seq},"ts_ms":{ts},"service":"ingestor","latency_ms":12.3'
    if mode == 1:
        # Unquoted / raw garbage line
        return f"CORRUPT_FRAME seq={seq} ts={ts} !!ERR_EOF!!"
    if mode == 2:
        # Invalid field types (string instead of float/int)
        return json.dumps(
            {
                "seq": seq,
                "ts_ms": ts,
                "service": "auth",
                "level": "ERROR",
                "latency_ms": "not_a_number",
                "bytes": -999,
            },
            separators=(",", ":"),
        )
    if mode == 3:
        # Missing required fields
        return json.dumps({"seq": seq, "level": "INFO"}, separators=(",", ":"))
    # Empty / whitespace-only line
    return "   "


def generate_file(
    out_path: Path,
    count: int,
    seed: int,
    poison_rate: float = 0.015,
    burst_every: int = 500,
    burst_len: int = 75,
) -> dict[str, int]:
    rng = random.Random(seed)
    base_ts_ms = 1_763_664_000_000
    valid_count = 0
    poison_count = 0

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8", newline="\n") as fh:
        for seq in range(count):
            in_burst = (seq % burst_every) < burst_len
            if rng.random() < poison_rate:
                line = make_poison_record(rng, seq, base_ts_ms)
                poison_count += 1
            else:
                line = make_valid_record(rng, seq, base_ts_ms, in_burst)
                valid_count += 1
            fh.write(line + "\n")

    return {"total": count, "valid": valid_count, "poison": poison_count}


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate NDJSON telemetry fixtures.")
    parser.add_argument("--out", type=Path, default=Path("data/telemetry_100k.jsonl"))
    parser.add_argument("--count", type=int, default=100_000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--poison-rate", type=float, default=0.015)
    args = parser.parse_args()

    stats = generate_file(args.out, args.count, args.seed, args.poison_rate)
    print(f"Wrote {args.out}: {stats}")


if __name__ == "__main__":
    main()