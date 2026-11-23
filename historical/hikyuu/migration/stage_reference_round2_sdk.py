"""Stage an isolated, content-addressed copy of the already inspected SDK.

This changes neither the installed Hikyuu environment nor running services.
The caller must separately run the read-only SDK and dependency checks.
"""
import argparse
import hashlib
from importlib import metadata
import json
import os
from pathlib import Path
import re
import shutil
import stat
import tempfile


PACKAGES = {'tdxhub-sdk': ('0.5.1', 'tdxhub'), 'tenacity': ('9.2.1', 'tenacity')}
DEFAULT_ROOT = Path('/opt/data-platform/hikyuu/reference_sdks')


def tree_hash(root):
    root = Path(root)
    items = []
    total = 0
    for path in sorted(root.rglob('*')):
        if path.is_symlink():
            raise ValueError('SDK tree contains a symlink')
        if path.is_file():
            relative = path.relative_to(root).as_posix()
            size = path.stat().st_size
            total += size
            if (len(items) >= 5000 or size > 32 * 1024 * 1024
                    or total > 128 * 1024 * 1024):
                raise ValueError('SDK tree exceeds staging limits')
            items.append([relative, hashlib.sha256(path.read_bytes()).hexdigest()])
    return hashlib.sha256(json.dumps(items, separators=(',', ':')).encode()).hexdigest(), len(items)


def stage(source_site, root):
    source_site, root = Path(source_site), Path(root)
    if not source_site.is_absolute() or source_site.is_symlink() or not source_site.is_dir():
        raise ValueError('Invalid SDK source site')
    if not root.is_absolute() or root.is_symlink():
        raise ValueError('Invalid SDK destination root')
    roots = []
    for name, (version, package) in PACKAGES.items():
        found = list(metadata.distributions(path=[str(source_site)], name=name))
        if len(found) != 1 or found[0].version != version:
            raise ValueError('SDK source version differs: ' + name)
        package_path = source_site / package
        info_path = Path(found[0]._path)
        if (package_path.is_symlink() or not package_path.is_dir()
                or info_path.is_symlink() or not info_path.is_dir()
                or info_path.parent.resolve() != source_site.resolve()):
            raise ValueError('SDK source package path is invalid')
        tree_hash(package_path)
        tree_hash(info_path)
        roots.extend((package_path, info_path))
    root.mkdir(parents=True, exist_ok=True)
    temp = Path(tempfile.mkdtemp(prefix='.round2-', dir=root))
    try:
        for src in roots:
            shutil.copytree(src, temp / src.name,
                            ignore=shutil.ignore_patterns('__pycache__', '*.pyc'))
        if os.name == 'posix':
            temp.chmod(0o755)
            for path in temp.rglob('*'):
                path.chmod(0o755 if path.is_dir() else 0o644)
        digest, files = tree_hash(temp)
        target = root / ('round2-' + digest)
        if temp.resolve().parent != root.resolve() or target.parent.resolve() != root.resolve():
            raise ValueError('SDK staging paths escaped the destination root')
        if target.is_symlink():
            raise ValueError('Existing SDK overlay is a symlink')
        if target.exists():
            if not target.is_dir() or tree_hash(target) != (digest, files):
                raise ValueError('Existing SDK overlay differs')
        else:
            os.rename(temp, target)
            if os.name == 'posix':
                fd = os.open(root, os.O_RDONLY)
                try:
                    os.fsync(fd)
                finally:
                    os.close(fd)
        return dict(status='REFERENCE_ROUND2_SDK_STAGED', sdk_root=str(target),
                    sha256=digest, files=files, production_writes=False,
                    running_processes_changed=False)
    finally:
        if temp.exists():
            if temp.resolve().parent != root.resolve() or not temp.name.startswith('.round2-'):
                raise ValueError('Refusing to remove an unexpected staging directory')
            shutil.rmtree(temp)


def verify_overlay(path):
    path = Path(path)
    if (not path.is_absolute() or path.is_symlink() or not path.is_dir()
            or not re.fullmatch(r'round2-[0-9a-f]{64}', path.name)):
        raise ValueError('Invalid content-addressed SDK overlay')
    digest, _ = tree_hash(path)
    if path.name != 'round2-' + digest:
        raise ValueError('SDK overlay content changed')
    if os.name == 'posix' and path.parent == DEFAULT_ROOT:
        # The fixed root is shared with the production service. Reject a
        # content-correct but user-writable overlay and writable ancestors.
        for item in (path, *path.rglob('*'), DEFAULT_ROOT, *DEFAULT_ROOT.parents):
            if item.is_symlink():
                raise ValueError('SDK overlay contains a symlink')
            info = item.stat()
            if info.st_uid != 0 or info.st_mode & (stat.S_IWGRP | stat.S_IWOTH):
                raise ValueError('SDK overlay is not protected')
    return path.resolve(strict=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--source-site', required=True, type=Path)
    args = parser.parse_args()
    if os.name != 'posix' or os.geteuid() != 0:
        raise ValueError('SDK staging requires the Linux service owner')
    print(json.dumps(stage(args.source_site, DEFAULT_ROOT), ensure_ascii=True), flush=True)


if __name__ == '__main__':
    main()
