"""Count client-verified block tips per reader in each measurement window."""
import argparse
import gzip
import json
from pathlib import Path


def progress(traces):
    params = json.loads((traces / "parameters.json").read_text())
    start, stop = params["measure_start"], params["measure_stop"]
    width = params["window_seconds"] * 1_000_000_000
    stages = ["primary", "hard", "receipt"] if params["batch"] else ["native", "receipt"]
    counts = {stage: [0 for _ in range(start, stop, width)] for stage in stages}
    for stage in stages:
        path = traces / (stage + ".tsv")
        source = path.open("rb") if path.exists() else gzip.open(path.with_suffix(".tsv.gz"), "rb")
        with source:
            for line in source:
                if b"\tVERIFIED " not in line:
                    continue
                timestamp, _, reader, _, _, verified = line.split()
                if reader.decode() != stage or timestamp != verified:
                    raise ValueError(f"invalid verified event in {path}")
                when = int(timestamp)
                if start <= when < stop:
                    counts[stage][(when - start) // width] += 1
    return counts


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("traces", type=Path)
    print(json.dumps(progress(parser.parse_args().traces), indent=2))
