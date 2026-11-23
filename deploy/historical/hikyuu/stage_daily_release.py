"""Export a pinned daily release without checking out or changing running code."""
import argparse
import hashlib
import io
import json
from pathlib import Path, PurePosixPath
import subprocess
import zipfile


LAUNCHER = '''import hashlib
import json
import os
from pathlib import Path
import runpy
import sys

def main():
    sys.dont_write_bytecode = True
    root = Path(__file__).resolve().parent
    manifest = json.loads((root / "release.json").read_text(encoding="utf-8"))
    for name, expected in manifest["files"].items():
        path = root / "code" / name
        if path.is_symlink() or hashlib.sha256(path.read_bytes()).hexdigest() != expected:
            raise RuntimeError("Release file differs: " + name)
    allowed = {
        "run_daily_market_capture", "run_daily_market_worker",
        "prepare_daily_market_plan", "capture_daily_market_calendar",
        "run_daily_automatic_server", "run_daily_automatic_capture", "run_daily_reboot_guard",
        "run_daily_recovery_alert",
        "prepare_older_market_quarter_plan", "run_market_minute_worker", "run_older_market_backfill",
        "audit_recent_market_continuity",
        "capture_recent_market_calendar", "prepare_recent_market_plan",
        "run_recent_market_capture", "run_recent_market_worker",
        "run_hikyuu_reference_daily",
        "prepare_daily_market_supplements",
        "run_daily_supplement_server",
        "run_daily_supplement_capture",
        "run_daily_supplement_manager",
    }
    if len(sys.argv) < 2 or sys.argv[1] not in allowed:
        raise SystemExit("Specify an entry point: " + ", ".join(sorted(allowed)))
    entry = sys.argv[1]
    module = "historical.hikyuu.ingest." + entry
    os.chdir(manifest["repository"])
    sys.path.insert(0, str(root / "code"))
    import historical
    package = getattr(historical, "__file__", None)
    if not package or Path(package).resolve() != (root / "code" / "historical" / "__init__.py").resolve():
        raise RuntimeError("Historical package was loaded outside the pinned release")
    sys.argv = [module, *sys.argv[2:]]
    if entry == "run_hikyuu_reference_daily":
        migration = root / "code" / "historical" / "hikyuu" / "migration"
        sys.path.insert(0, str(migration))
        runpy.run_path(str(migration / "run_hikyuu_reference_daily.py"), run_name="__main__")
    else:
        runpy.run_module(module, run_name="__main__")

if __name__ == "__main__":
    main()
'''


def stage(repo, revision):
    repo = Path(repo).resolve(strict=True)
    def git(*args):
        return subprocess.check_output(['git', '-C', str(repo), *args])
    commit = git('rev-parse', '--verify', revision + '^{commit}').decode().strip()
    archive = git('archive', '--format=zip', commit, '--',
                  'historical/__init__.py', 'historical/hikyuu', 'historical/qmt_kline')
    entries = {}
    with zipfile.ZipFile(io.BytesIO(archive)) as bundle:
        for item in bundle.infolist():
            if item.is_dir():
                continue
            path = PurePosixPath(item.filename)
            if (path.is_absolute() or '..' in path.parts or '\\' in item.filename
                    or item.filename[:1] == '/' or ':' in item.filename
                    or (item.external_attr >> 16) & 0o170000 == 0o120000):
                raise ValueError('Unsafe archive entry')
            entries[item.filename] = bundle.read(item)
    release = repo / 'artifacts/historical/hikyuu/daily_releases' / commit
    manifest = dict(commit=commit, repository=str(repo),
                    files={name: hashlib.sha256(data).hexdigest()
                           for name, data in sorted(entries.items())})
    outputs = {release/'code'/name: data for name, data in entries.items()}
    outputs[release/'run.py'] = LAUNCHER.encode()
    outputs[release/'release.json'] = json.dumps(manifest, sort_keys=True, indent=2).encode()
    # Check all existing files before filling an interrupted export. Never overwrite.
    for path, data in outputs.items():
        for parent in [path, *path.parents]:
            if parent == repo:
                break
            if parent.is_symlink():
                raise ValueError('Unexpected release symlink: ' + str(parent))
        if path.exists() and (not path.is_file() or path.read_bytes() != data):
            raise ValueError('Existing release differs: ' + str(path))
    for path, data in outputs.items():
        if not path.exists():
            path.parent.mkdir(parents=True, exist_ok=True)
            with path.open('xb') as stream:
                stream.write(data)
    return dict(status='DAILY_RELEASE_STAGED', commit=commit,
                files=len(entries), launcher=str(release/'run.py'),
                production_writes=False, running_processes_changed=False)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--repo', required=True)
    parser.add_argument('--revision', required=True)
    args = parser.parse_args()
    print(json.dumps(stage(args.repo, args.revision)), flush=True)
