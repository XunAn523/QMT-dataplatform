"""Read-only VIP cache inventory. No deletion API is provided."""
import argparse
from collections import Counter
import json
from pathlib import Path
import shutil


def inventory(vip_cache, daily_cache):
    vip, daily = Path(vip_cache).resolve(strict=True), Path(daily_cache).resolve(strict=True)
    if not vip.is_dir() or not daily.is_dir():
        raise ValueError('cache directories required')
    overlap = vip == daily or vip.is_relative_to(daily) or daily.is_relative_to(vip)
    counts, sizes = Counter(), Counter()
    links = 0
    import os
    for directory, dirs, files in os.walk(vip, followlinks=False):
        for name in list(dirs):
            child = Path(directory) / name
            if child.is_symlink() or getattr(child.lstat(), 'st_file_attributes', 0) & 0x400:
                dirs.remove(name)
                links += 1
        for name in files:
            path = Path(directory) / name
            if path.is_symlink() or getattr(path.lstat(), 'st_file_attributes', 0) & 0x400:
                links += 1
                continue
            counts[path.suffix.lower()] += 1
            sizes[path.suffix.lower()] += path.stat().st_size
    return {'status': 'CACHE_CLEANUP_NOT_VERIFIED', 'vip_cache': str(vip),
            'daily_cache': str(daily), 'paths_overlap': overlap,
            'file_count': sum(counts.values()), 'bytes': sum(sizes.values()),
            'free_bytes': shutil.disk_usage(vip).free, 'skipped_links': links,
            'extensions': {ext: {'files': counts[ext], 'bytes': sizes[ext]} for ext in sorted(counts)},
            'automatic_deletion_enabled': False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--vip-cache', required=True)
    parser.add_argument('--daily-cache', required=True)
    args = parser.parse_args()
    print(json.dumps(inventory(args.vip_cache, args.daily_cache), ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
