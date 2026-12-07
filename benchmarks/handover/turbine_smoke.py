"""Verify evidence from the native Agave packet, custody and BLS vote paths."""
import json


def events(path):
    rows = []
    for line in path.read_text(errors="replace").splitlines():
        if line.startswith("TURBINE "):
            _, stamp, event, slot, digest, *related = line.split()
            rows.append(dict(time=int(stamp), event=event, block=(int(slot), digest),
                             related=(int(related[0]), related[1]) if related else None))
    return rows


def sources(client):
    return [(int(row[1]), row[2]) for line in client.read_text().splitlines()
            if (row := line.split())[:1] == ["SOURCE"]]


def repair_vote(log, client):
    source = sources(client)
    if len(source) != 4:
        return None
    rows = events(log)
    held = next((r for r in rows if r["event"] == "withheld" and r["block"] == source[1]), None)
    blocked = [r for r in rows if r["event"] == "blocked" and r["related"] == source[1]]
    repaired = next((r for r in rows if r["event"] == "repaired" and r["block"] == source[1]), None)
    if not (held and blocked and repaired):
        return None
    assert blocked[0]["time"] < repaired["time"]
    proposals = {r["block"] for r in blocked}
    votes = [r for r in rows if r["event"] == "vote" and r["block"] in proposals]
    assert all(v["time"] >= repaired["time"] for v in votes)
    parents = {r["block"]: r["related"] for r in rows if r["event"] == "retained"}
    for admission in rows:
        if admission["event"] != "admitted" or admission["related"] != source[-1] or admission["block"] not in proposals:
            continue
        for vote in rows:
            if vote["event"] != "vote" or vote["time"] < max(repaired["time"], admission["time"]):
                continue
            chain = [vote["block"]]
            while chain[-1] != admission["block"] and chain[-1] in parents:
                parent = parents[chain[-1]]
                assert parent[0] < chain[-1][0]
                chain.append(parent)
            if chain[-1] == admission["block"]:
                return dict(withheld=held, blocked=blocked[0], repaired=repaired, admitted=admission,
                            signed=vote, signed_ancestry=chain)
    return None


def verify(output):
    client = output / "client.log"
    source = sources(client)
    assert len(source) == 4
    data = (output / "checkpoint.bin").read_bytes()
    seal = (output / "seal.bin").read_bytes()
    assert seal.startswith(b"AGVSEAL1")
    # wincode Record has the 40-byte WAN parent, the Option tag, and a sized byte vector.
    assert data[40] == 1 and int.from_bytes(data[41:49], "little") == len(seal)
    assert data[49:] == seal
    primary = [r for i in range(4) for r in events(output / f"primary-{i}-validator.log")]
    # The fourth block can begin broadcast while the preceding block is still
    # reaching receivers. No certificate can predate its first native signature.
    fourth = min(r["time"] for r in primary if r["event"] == "vote" and r["block"][0] >= source[-1][0])
    for i in range(1, 4):
        rows = events(output / f"wan-{i}-validator.log")
        early = [next((r for r in rows if r["event"] == "received" and r["block"] == b and r["time"] < fourth), None)
                 for b in source[:3]]
        executed = [r for r in rows if r["event"] == "executed" and r["block"] in source[:3] and r["time"] < fourth]
        if all(early) and executed:
            break
    else:
        raise AssertionError("no voter both retained the three originals and executed a source block before the fourth block could be certified")
    repair = repair_vote(output / "wan-0-validator.log", client)
    assert repair
    result = dict(source=source, record_bytes=len(data), seal_bytes=len(seal), voter=i, early=early, executed_before_checkpoint=executed, first_possible_certifying_vote=fourth, **repair)
    (output / "stream.json").write_text(json.dumps(result, indent=2)+"\n")


def before_checkpoints(log, finalized=None, timeout=90):
    """Read one validator log while all LAN checkpoint publishers are held."""
    import re
    import time
    final_event = re.compile(r"Finalized Block \{ slot: (\d+), block_id: BlockId\(([1-9A-HJ-NP-Za-km-z]+)\)")
    targets = {tuple(block) for block in finalized} if finalized is not None else None
    found, received = set(), set()
    deadline = time.monotonic() + timeout
    with log.open(errors="replace") as rows:
        while time.monotonic() < deadline:
            line = rows.readline()
            if not line:
                time.sleep(.05)
                continue
            if targets is None:
                match = final_event.search(line)
                if match and int(match[1]) > 0:
                    found.add((int(match[1]),match[2]))
                if len(found) == 3:
                    return sorted(found)
            elif line.startswith("TURBINE "):
                fields = line.split()
                if len(fields) == 5:
                    _, _, event, slot, digest = fields
                    block = int(slot), digest
                    if event == "received":
                        received.add(block)
                    elif event == "executed" and block in received and block in targets:
                        found.add(block)
                    if found == targets:
                        return sorted(found)
    raise TimeoutError("missing finalized LAN blocks or eager WAN execution while checkpoints were held")


def confirm_stream(output, early):
    certified = sources(output/"client.log")
    receipts = [line.split() for line in (output/"client.log").read_text().splitlines()]
    hard = {row[3] for row in receipts if row[:2] == ["EXEC","hard"] or
            row[:2] == ["LOCALLY_VERIFIED", "hard"] and row[4] == "ok"}
    primary = {row[3] for row in receipts if row[:2] == ["EXEC","primary"] or
               row[:2] == ["LOCALLY_VERIFIED", "primary"] and row[4] == "ok"}
    covered = {(int(r[2]),r[3]) for r in receipts if r[:2] == ["BLOCK","hard"]}
    matched = sorted(covered.intersection(tuple(row) for row in early))
    if len(certified) != 4 or len(matched) != 3 or not primary.intersection(hard):
        raise ValueError("missing authenticated evidence of replay before checkpoint publication")
    (output/"stream.json").write_text(json.dumps(dict(voter=1, executed_while_publishers_held=early,
        first_certified_range=certified, matched=matched, hard_verified_transfers=sorted(primary & hard)), indent=2)+"\n")


if __name__ == "__main__":
    import argparse
    from pathlib import Path
    parser = argparse.ArgumentParser(description="Observe native execution with checkpoint publication held")
    parser.add_argument("validator_log", type=Path)
    parser.add_argument("--blocks",type=json.loads,help="three exact LAN-finalized block IDs to observe on a WAN voter")
    args = parser.parse_args()
    print(json.dumps(before_checkpoints(args.validator_log,args.blocks)), flush=True)
