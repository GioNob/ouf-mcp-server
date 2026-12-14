"""Require fresh go test -json evidence for the installer suite."""

import json
import re
import sys


MODULE = "github.com/GioNob/ouf-mcp-server"
CLI = MODULE + "/cmd/ouf-mcp"
POSTGRES = MODULE + "/internal/adapter/postgres"
REQUIRED = {
    (CLI, "TestEmptyStartBindings"),
    (CLI, "TestEmptyStartInstaller"),
    (CLI, "TestEmptyStartManifest"),
    (CLI, "TestEmptyStartRedaction"),
    (CLI, "TestEmptyStartHTTPS"),
    (POSTGRES, "TestEmptyStartStatusForwarding"),
    (POSTGRES, "TestEmptyStartFingerprintLog"),
    (POSTGRES, "TestEmptyStartNative"),
    (POSTGRES, "TestMigrationHistory"),
}


def check(lines):
    running = set()
    passed = set()
    packages = set()
    locations = {}
    for line in lines:
        event = json.loads(line)
        package, action = event.get("Package"), event["Action"]
        test = event.get("Test", "")
        key = (package, test)
        if action == "output":
            # Keep diagnostics actionable without forwarding raw process logs.
            source = re.match(r"\s*([\w.-]+\.go:\d+):", event.get("Output", ""))
            if source:
                locations[key] = source.group(1)
            continue
        if action in ("fail", "build-fail", "skip"):
            raise ValueError(f"{action}: {package} {test} {locations.get(key, '')}".rstrip())
        if not test:
            if action == "pass":
                packages.add(package)
            continue
        if action == "run":
            running.add(key)
        elif action == "pass":
            if key not in running:
                raise ValueError(f"pass without run: {package} {test}")
            running.remove(key)
            passed.add(key)

    missing = (REQUIRED - passed) | running
    if missing:
        raise ValueError(f"missing or incomplete tests: {sorted(missing)}")
    if not {CLI, POSTGRES} <= packages:
        raise ValueError("missing package pass")
    return passed


if __name__ == "__main__":
    try:
        # Drain the focused suite before rejecting it so Go can finish cleanup.
        passed = check(sys.stdin.readlines())
    except (ValueError, KeyError) as error:
        sys.exit(f"Empty start qualification failed: {error}")
    for package, test in sorted(passed):
        if "/" not in test:
            print(f"PASS {package} {test}")
    print(f"Installer tests including subtests: {len(passed)} passed, 0 skipped")
