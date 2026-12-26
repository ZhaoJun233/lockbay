"""Fail-closed recovery of interrupted two-directory database replacement."""

import hashlib
import json
import os
import stat
from pathlib import Path

SUFFIXES = ('', '-wal', '-shm', '-journal')


def check(condition, message):
    if not condition:
        raise ValueError(message)


def regular(path):
    info = path.lstat()
    check(stat.S_ISREG(info.st_mode) and info.st_nlink == 1 and
          not getattr(info, 'st_file_attributes', 0) & 0x400, f'Unsafe file: {path}')
    return path


def digest(path):
    with regular(path).open('rb') as source:
        return hashlib.file_digest(source, 'sha256').hexdigest()


def recover(targets, folder):
    journal = regular(folder / '.restore.json')
    record = json.loads(journal.read_text(encoding='utf-8'))
    check(record.get('targets') == list(map(str, targets)), 'Recovery target mismatch')
    families = record.get('families')
    check(type(families) is list and len(families) == len(targets), 'Invalid recovery manifest')
    for target, item in zip(targets, families, strict=True):
        check(item.get('target') == target.name and item.get('parent') == target.parent.name,
              'Recovery path mismatch')
        batch = item.get('batch')
        check(type(batch) is str and batch.startswith('.before-') and len(batch) == 40,
              'Invalid recovery directory')
        originals = item.get('originals')
        check(type(originals) is dict and set(originals) <= {target.name + suffix for suffix in SUFFIXES},
              'Invalid recovery family')
        old_dir = target.parent / batch
        check(old_dir.is_dir() and not old_dir.is_symlink() and not old_dir.is_junction(),
              'Missing recovery directory')
        for suffix in reversed(SUFFIXES):
            name = target.name + suffix
            original = old_dir / name
            destination = target.parent / name
            if name in originals:
                if os.path.lexists(original):
                    if os.path.lexists(destination):
                        destination.rename(old_dir / ('failed-' + name))
                    original.rename(destination)
                check(os.path.lexists(destination) and digest(destination) == originals[name],
                      'Recovery digest mismatch')
            elif os.path.lexists(destination):
                destination.rename(old_dir / ('failed-' + name))
    journal.unlink()
    print('Recovered original database families and verified all six-file hashes')


def recovery_targets(repo, data, folder):
    journal = regular(folder / '.restore.json')
    record = json.loads(journal.read_text(encoding='utf-8'))
    targets = record.get('targets')
    boards = []
    for zone in ('.harness', '.lockbay'):
        state = repo / zone
        check(not state.is_symlink() and not state.is_junction(), 'Redirected workspace state')
        boards.append(str((state / 'blackboard.db').resolve()))
    check(type(targets) is list and len(targets) == 2 and targets[1] == str((data / 'audit.db').resolve())
          and targets[0] in boards, 'Recovery target mismatch')
    return [Path(target) for target in targets]
