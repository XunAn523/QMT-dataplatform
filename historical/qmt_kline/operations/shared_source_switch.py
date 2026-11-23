"""Enable or disable shared CSVs for new QMT backfill dates."""
import argparse
import json
from pathlib import Path

from ..collection import backfill_flow_state as flow
from ..collection import backfill_shared_source as shared


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--state-root', required=True)
    state = parser.add_mutually_exclusive_group(required=True)
    state.add_argument('--enable', action='store_true')
    state.add_argument('--disable', action='store_true')
    args = parser.parse_args(argv)
    root = Path(args.state_root).resolve(strict=True)
    plan = flow.load_plan(str(root / 'plan.json'))
    value = shared.set_enabled(str(root), plan, args.enable)
    print(json.dumps({'status': 'SHARED_SOURCE_ENABLED' if args.enable else
                      'SHARED_SOURCE_DISABLED', **value}, sort_keys=True))


if __name__ == '__main__':
    main()
