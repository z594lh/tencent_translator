"""单服务器Linux共享锁；只创建固定目录和白名单锁文件。"""
import hashlib
import os
from core.locking import BusyError, FileLock
from pathlib import Path

from services.cron_tasks.catalog import GROUPS, LEGACY_HTTP_GROUPS, ROOT, supported

STATE_ROOT = ROOT / 'log' / 'cron-control'


def identity():
    if not supported():
        return '', -1
    machine = Path('/etc/machine-id').read_text().strip()
    boot = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    return hashlib.sha256(f'{machine}:{boot}:{ROOT}'.encode()).hexdigest(), os.getuid()


def host_identity():
    """稳定主机身份用于拒绝第二台服务器接管；重启不改变此值。"""
    if not supported():
        return ''
    machine = Path('/etc/machine-id').read_text().strip()
    return hashlib.sha256(f'{machine}:{ROOT}'.encode()).hexdigest()


def safe_directory(name):
    directory = STATE_ROOT / name
    for path in (ROOT / 'log', STATE_ROOT, directory):
        if path.is_symlink():
            raise RuntimeError('任务目录不允许使用符号链接')
        path.mkdir(mode=0o700, exist_ok=True)
    return directory


class TaskLock(FileLock):
    """子进程继承fd，即使父执行器异常退出也不能提前释放实际任务的锁。"""
    def __init__(self, group):
        if group not in GROUPS and group not in LEGACY_HTTP_GROUPS and group != '_worker':
            raise ValueError('未知任务锁')
        self.group = group
        super().__init__()

    def __enter__(self):
        if not supported():
            raise RuntimeError('当前环境不支持任务执行')
        return self.acquire(safe_directory('locks') / f'{self.group}.lock')


def is_busy(group):
    try:
        with TaskLock(group):
            return False
    except BusyError:
        return True
