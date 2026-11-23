from __future__ import annotations

import json

from realtime.deployment.cutover_rehearsal import run_three_cutover_rehearsals


def main() -> int:
    report = run_three_cutover_rehearsals()
    print(json.dumps(report, sort_keys=True))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
