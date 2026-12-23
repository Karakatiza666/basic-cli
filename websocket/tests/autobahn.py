#!/usr/bin/env python3
"""Run the Autobahn test suite, the usual conformance tests for WebSocket, against both sides.

It needs Docker on Linux. Usage: ROC=path/to/roc python3 tests/autobahn.py [--package URL_OR_FILE]
"""
import argparse
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time

import run

# crossbario/autobahn-testsuite:25.10.1
IMAGE = "crossbario/autobahn-testsuite@sha256:519915fb568b04c9383f70a1c405ae3ff44ab9e35835b085239c258b6fac3074"
# 12 and 13 are for compression, which the package does not have.
CASES = {"cases": ["*"], "exclude-cases": ["12.*", "13.*"], "exclude-agent-cases": {}}
PORT = 9001


def docker(mode: str, spec: dict, directory: Path) -> list[str]:
    (directory / "spec.json").write_text(json.dumps(spec), encoding="utf-8")
    user = f"{os.getuid()}:{os.getgid()}"
    return ["docker", "run", "--rm", "--network=host", "--user", user, "-v", f"{directory}:/work", "-w", "/work", IMAGE, "wstest", "-m", mode, "-s", "/work/spec.json"]


def check(name: str, report: Path) -> bool:
    (results,) = json.loads((report / "index.json").read_text(encoding="utf-8")).values()
    bad = {case: result for case, result in results.items() if not {result["behavior"], result["behaviorClose"]} <= {"OK", "NON-STRICT", "INFORMATIONAL"}}
    print(f"{name}: {len(results)} cases, {len(bad)} failed, {sum(r['behavior'] == 'NON-STRICT' for r in results.values())} non-strict")
    for case, result in bad.items():
        print(f"  {case}: {result['behavior']}, close {result['behaviorClose']}")
    return len(results) > 200 and not bad


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package", help="test this bundle (URL or file) and not the source")
    package = parser.parse_args().package
    if package and not package.startswith("https://"):
        package = run.serve_file(Path(package))
    client, server_program = run.build("tests/client.roc", package), run.build("tests/server.roc", package)
    passed = []
    with tempfile.TemporaryDirectory() as temporary:
        directory = Path(temporary)

        server = run.Server(server_program)
        spec = {"outdir": "/work/server", "servers": [{"agent": "threaded-cli", "url": f"ws://127.0.0.1:{server.port}/big"}], **CASES}
        subprocess.run(docker("fuzzingclient", spec, directory), check=True, stdout=subprocess.DEVNULL)
        server.process.kill()
        passed.append(check("server", directory / "server"))

        spec = {"outdir": "/work/client", "url": f"ws://127.0.0.1:{PORT}", **CASES}
        fuzzer = subprocess.Popen(docker("fuzzingserver", spec, directory), stdout=subprocess.DEVNULL)
        try:
            for _ in range(300):
                try:
                    socket.create_connection(("127.0.0.1", PORT)).close()
                    break
                except ConnectionRefusedError:
                    time.sleep(0.1)
            subprocess.run([client, "autobahn", f"ws://127.0.0.1:{PORT}"], check=True)
            passed.append(check("client", directory / "client"))
        finally:
            fuzzer.terminate()
            fuzzer.wait()
    sys.exit(not all(passed))


if __name__ == "__main__":
    main()
