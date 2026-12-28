"""Report only known Comet switch events for the four disposable validators."""

from collections import Counter, defaultdict
import re
import shlex
import subprocess
import sys

# Compose prefixes the timestamped Comet console log with the service name.
LINE = re.compile(
    r"^(?:[\w.-]+[-_])?cometbft([0-3])[-_]1\s+\|\s+"
    r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d+)?Z)\s+(.*)$"
)
P2P = re.compile(r"[IED]\[[^\]]+\]\s+(.+?)\s+module=p2p\s+(.*)$")
EVENTS = {
    "Stopping peer for error": "disconnect",
    "Reconnecting to peer": "start",
    "Error reconnecting to peer. Trying again": "retry",
    "Failed to reconnect to peer. Beginning exponential backoff": "backoff",
    "Failed to reconnect to peer. Giving up": "gave_up",
}
LIMIT = 4096


def summarize(lines, nodes):
    # Keep raw errors, addresses and peer IDs out of the diagnostic record.
    edges = defaultdict(list)
    coverage = defaultdict(list)
    unmatched = 0
    for line in lines:
        match = LINE.match(line)
        if not match:
            continue
        source, timestamp, text = match.groups()
        coverage[source].append(timestamp)
        record = P2P.match(text)
        if not record:
            continue
        message, fields = record.groups()
        event = EVENTS.get(message)
        if not event:
            continue
        try:
            values = dict(word.split("=", 1) for word in shlex.split(fields) if "=" in word)
        except ValueError:
            unmatched += 1
            continue
        peer_id = values.get("addr", "").partition("@")[0]
        if event == "disconnect":
            peer = re.search(r" ([0-9a-f]{40}) (in|out)\}$", values.get("peer", ""))
            peer_id = peer[1] if peer else ""
            if peer:
                event += ":" + peer[2]
        if peer_id not in nodes or nodes.index(peer_id) == int(source):
            unmatched += 1
            continue
        attempt = values.get("tries", "")
        if event == "retry" and re.fullmatch(r"[0-9]{1,4}", attempt):
            event += ":" + attempt
        edges[source, nodes.index(peer_id)].append((timestamp, event))

    print(f"mesh switch trace: edges={len(edges)} unmatched={unmatched} tail_per_node={LIMIT}")
    for node in "0123":
        stamps = coverage[node]
        print(f"mesh log node={node} lines={len(stamps)} first={min(stamps, default='none')} "
              f"last={max(stamps, default='none')} at_limit={int(len(stamps) >= LIMIT)}")
    for (source, target), events in sorted(edges.items()):
        events.sort(key=lambda item: item[0])
        counts = Counter(event.split(":")[0] for _, event in events)
        # Preserve the transition even if many retries straddle it.
        keep = {0, 1, len(events) - 2, len(events) - 1}
        for i, (_, event) in enumerate(events):
            if event == "backoff":
                keep.add(i)
                break
        samples = [f"{ts}/{event}" for i, (ts, event) in enumerate(events) if i in keep]
        totals = " ".join(f"{key}={counts[key]}" for key in EVENTS.values())
        print(f"mesh switch {source}->{target} {totals} omitted={len(events)-len(samples)} "
              + " ".join(samples))


def main():
    since, gate, *args = sys.argv[1:]
    nodes, compose = args[:4], args[4:]
    if not since or not gate or len(set(nodes)) != 4 or compose[:2] != ["docker", "compose"]:
        sys.exit("mesh switch trace unavailable: missing fixture context")
    print(f"mesh switch window: since={since} gate_open={gate}", flush=True)
    try:
        logs = subprocess.run(
            [*compose, "logs", "--no-color", "--timestamps", f"--since={since}",
             f"--tail={LIMIT}", *(f"cometbft{i}" for i in range(4))],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, check=True, timeout=10,
        )
    except (OSError, subprocess.SubprocessError) as error:
        sys.exit(f"mesh switch trace unavailable: {type(error).__name__}")
    summarize(logs.stdout.decode("utf-8", "replace").splitlines(), nodes)


if __name__ == "__main__":
    main()
