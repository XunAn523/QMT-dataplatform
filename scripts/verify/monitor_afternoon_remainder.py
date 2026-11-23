"""Afternoon entry point for the shared bounded, profile-bound collector.

Requires --date and --profile for execution; default remains zero-network dry run.
Safety gates, locks, budgets and evidence format are identical to morning runs.
"""
from __future__ import annotations

import sys

from scripts.verify.monitor_acceptance_window import main as run_window


def main(argv=None):
    args=list(sys.argv[1:] if argv is None else argv)
    if '--plan' in args or any(arg.startswith('--plan=') for arg in args):
        raise ValueError('afternoon_entry_plan_fixed')
    return run_window(args+['--plan','afternoon'])


if __name__=='__main__':
    raise SystemExit(main())
