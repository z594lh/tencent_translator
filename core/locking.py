"""Linux 非阻塞文件锁。调用方校验业务锁名及目录，锁随最后一个共享描述符关闭而释放。"""
import os


class BusyError(Exception):
    pass


class FileLock:
    def __init__(self):
        self.fd = None

    def acquire(self, path):
        import fcntl
        self.fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            fcntl.flock(self.fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            os.close(self.fd)
            self.fd = None
            raise BusyError('相关任务正在执行，请稍后再试') from None
        except Exception:
            os.close(self.fd)
            self.fd = None
            raise
        return self

    def __exit__(self, *_):
        # 只关闭本进程fd，不主动LOCK_UN，避免解除仍在子进程持有的同一锁。
        if self.fd is not None:
            os.close(self.fd)
            self.fd = None
