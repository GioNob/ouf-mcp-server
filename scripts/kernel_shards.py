"""Run one deterministic quarter of the kernel suite."""
import argparse
from collections import Counter
import re
import subprocess

PARTS = 4
PACKAGE = "./internal/kernel"
PREFIX = "^(Test|Example|Fuzz)"

# Separate the real CSV start waits and large scenario sweeps. Most long
# sleeps in CSV tests use synctest, so their literal durations mislead.
HEAVY = {
    "TestCSVStartWithoutEnvironmentAndLostCreate",
    "TestCSVJourneyUnderReadLimit",
    "TestCSVPace",
    "TestCSVJourneyFollowsOnlyNext",
}
DATABASE = {
    "TestPublishedNextOnlyRoundTrips",
    "TestLostEmptyCandidateDecisionResumesFromStatus",
    "TestLostDiscoveryErrorResumesFromStoredClock",
    "TestDiscoveryDeadlineSharedBetweenPublicAndPlannedReads",
    "TestFileBatchCSVHonorsGatewayStartContract",
}


def category(name):
    if name in HEAVY:
        return 0
    if "Postgres" in name or name in DATABASE:
        return 1
    return 2


def validate(names, parts):
    assigned = Counter(name for part in parts for name in part)
    if len(parts) != PARTS or not all(parts):
        raise ValueError("missing or empty kernel shard")
    if assigned != Counter(names) or any(n != 1 for n in assigned.values()):
        raise ValueError("missing, unexpected or duplicate kernel test")


def partition(names):
    ordered = sorted(names, key=lambda name: (category(name), name))
    parts = [ordered[i::PARTS] for i in range(PARTS)]
    validate(names, parts)
    return parts


def pattern(part):
    return "^(" + "|".join(map(re.escape, part)) + ")$"


def discover(flags):
    output = subprocess.check_output(
        ["go", "test", *flags, "-list", PREFIX, PACKAGE], text=True)
    return [line for line in output.splitlines() if re.match(PREFIX, line)]


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("index", type=int, choices=range(PARTS))
    parser.add_argument("--race", action="store_true")
    args = parser.parse_args()
    flags = ["-race"] if args.race else []
    part = partition(discover(flags))[args.index]
    print(f"Kernel shard {args.index}: {len(part)} tests", flush=True)
    subprocess.run(["go", "test", *flags, "-count=1", "-timeout=15m",
                    "-run", pattern(part), PACKAGE], check=True)
