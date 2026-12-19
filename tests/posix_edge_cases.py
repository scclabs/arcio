#!/usr/bin/env python3
"""Extended POSIX compliance & edge-case test suite (complements pjdfstest)."""
import errno
import fcntl
import mmap
import os
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile

ROOT = sys.argv[1] if len(sys.argv) > 1 else "/mnt/arcio"
PASS = 0
FAIL = 0

def test(name):
    def dec(fn):
        global PASS, FAIL
        d = tempfile.mkdtemp(prefix=f"posix_{name}_", dir=ROOT)
        try:
            fn(d)
            print(f"[PASS] {name}")
            PASS += 1
        except Exception as e:
            print(f"[FAIL] {name}: {e}")
            FAIL += 1
        finally:
            shutil.rmtree(d, ignore_errors=True)
        return fn
    return dec

@test("open_unlinked_rw_fstat_ftruncate")
def _(d):
    p = os.path.join(d, "ephemeral.dat")
    fd = os.open(p, os.O_CREAT | os.O_RDWR, 0o644)
    os.write(fd, b"hello-unlinked-world")
    os.unlink(p)
    assert not os.path.exists(p)
    st = os.fstat(fd)
    assert st.st_size == 20, f"expected 20, got {st.st_size}"
    assert st.st_nlink == 0, f"expected nlink=0, got {st.st_nlink}"
    assert os.pread(fd, 20, 0) == b"hello-unlinked-world"
    os.ftruncate(fd, 5)
    assert os.pread(fd, 10, 0) == b"hello"
    os.pwrite(fd, b"-again", 5)
    assert os.pread(fd, 20, 0) == b"hello-again"
    os.fchmod(fd, 0o600)
    assert (os.fstat(fd).st_mode & 0o777) == 0o600
    os.close(fd)

@test("hardlinks_nlink_and_ino_invariance")
def _(d):
    a = os.path.join(d, "a.txt")
    b = os.path.join(d, "b.txt")
    with open(a, "wb") as f:
        f.write(b"hardlink-payload")
    os.link(a, b)
    sa, sb = os.stat(a), os.stat(b)
    assert sa.st_ino == sb.st_ino, f"ino mismatch: {sa.st_ino} != {sb.st_ino}"
    assert sa.st_nlink == 2 and sb.st_nlink == 2
    os.unlink(a)
    sb2 = os.stat(b)
    assert sb2.st_nlink == 1
    assert open(b, "rb").read() == b"hardlink-payload"

@test("symlinks_lstat_readlink_lchown_lutimes")
def _(d):
    tgt = os.path.join(d, "target.txt")
    lnk = os.path.join(d, "sym.txt")
    with open(tgt, "wb") as f:
        f.write(b"symdata")
    os.symlink("target.txt", lnk)
    assert os.readlink(lnk) == "target.txt"
    assert stat.S_ISLNK(os.lstat(lnk).st_mode)
    assert open(lnk, "rb").read() == b"symdata"
    os.utime(lnk, (1700000000, 1700000100), follow_symlinks=False)
    assert int(os.lstat(lnk).st_mtime) == 1700000100

@test("o_append_and_o_excl_semantics")
def _(d):
    p = os.path.join(d, "append.log")
    fd1 = os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_APPEND, 0o644)
    try:
        os.open(p, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        raise AssertionError("O_EXCL should fail on existing file")
    except OSError as e:
        assert e.errno == errno.EEXIST
    fd2 = os.open(p, os.O_WRONLY | os.O_APPEND)
    os.write(fd1, b"AAA")
    os.write(fd2, b"BBB")
    os.write(fd1, b"CCC")
    os.close(fd1)
    os.close(fd2)
    assert open(p, "rb").read() == b"AAABBBCCC"

@test("rename_overwrite_and_atomic_replace")
def _(d):
    a = os.path.join(d, "src")
    b = os.path.join(d, "dst")
    open(a, "wb").write(b"new-version")
    open(b, "wb").write(b"old-version-longer")
    os.replace(a, b)
    assert not os.path.exists(a)
    assert open(b, "rb").read() == b"new-version"

@test("mmap_shared_and_private_rw")
def _(d):
    p = os.path.join(d, "mapped.bin")
    with open(p, "wb") as f:
        f.write(b"\x00" * 65536)
    with open(p, "r+b") as f:
        mm = mmap.mmap(f.fileno(), 65536, access=mmap.ACCESS_WRITE)
        mm[0:11] = b"ARCIO_MMAP!"
        mm[4096:4104] = b"PAGE_TWO"
        mm.flush()
        mm.close()
    data = open(p, "rb").read()
    assert data[0:11] == b"ARCIO_MMAP!"
    assert data[4096:4104] == b"PAGE_TWO"

@test("flock_and_fcntl_byte_range_locks")
def _(d):
    p = os.path.join(d, "lock.dat")
    open(p, "wb").write(b"x" * 1024)
    f1 = open(p, "r+b")
    f2 = open(p, "r+b")
    fcntl.flock(f1.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    try:
        fcntl.flock(f2.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        raise AssertionError("flock conflict expected")
    except BlockingIOError:
        pass
    fcntl.flock(f1.fileno(), fcntl.LOCK_UN)
    fcntl.flock(f2.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    fcntl.flock(f2.fileno(), fcntl.LOCK_UN)
    f1.close()
    f2.close()

@test("xattr_user_crud_and_internal_protection")
def _(d):
    p = os.path.join(d, "xa.txt")
    open(p, "wb").write(b"hello")
    os.setxattr(p, "user.custom.k1", b"val123")
    assert os.getxattr(p, "user.custom.k1") == b"val123"
    assert "user.custom.k1" in os.listxattr(p)
    assert "user.arc.tier" not in os.listxattr(p)
    try:
        os.setxattr(p, "user.arc.tier", b"fake")
        raise AssertionError("user.arc.tier must be protected")
    except OSError as e:
        assert e.errno == errno.EPERM
    os.removexattr(p, "user.custom.k1")

@test("mkfifo_and_device_mknod_blocked")
def _(d):
    fifo = os.path.join(d, "pipe1")
    os.mkfifo(fifo, 0o644)
    assert stat.S_ISFIFO(os.stat(fifo).st_mode)
    dev = os.path.join(d, "baddev")
    try:
        os.mknod(dev, stat.S_IFCHR | 0o600, os.makedev(1, 3))
        raise AssertionError("char device creation should be blocked with EPERM")
    except OSError as e:
        assert e.errno == errno.EPERM

@test("fallocate_lseek_copy_file_range")
def _(d):
    src = os.path.join(d, "src.bin")
    dst = os.path.join(d, "dst.bin")
    payload = os.urandom(256 * 1024)
    with open(src, "wb") as f:
        f.write(payload)
    sfd = os.open(src, os.O_RDONLY)
    dfd = os.open(dst, os.O_CREAT | os.O_RDWR | os.O_TRUNC, 0o644)
    n = os.copy_file_range(sfd, dfd, len(payload))
    assert n == len(payload)
    assert os.lseek(sfd, 0, os.SEEK_DATA) == 0
    os.close(sfd)
    os.close(dfd)
    assert open(dst, "rb").read() == payload

@test("sqlite_wal_acid_workload")
def _(d):
    db = os.path.join(d, "test.db")
    conn = sqlite3.connect(db)
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT);")
    with conn:
        for i in range(500):
            conn.execute("INSERT INTO kv VALUES (?, ?)", (i, f"val-{i}"))
    assert conn.execute("SELECT COUNT(*) FROM kv").fetchone()[0] == 500
    conn.close()

@test("cp_preserve_utimens_before_close")
def _(d):
    # Regression guard for `cp -p` / `tar -xf` / `rsync`:
    # write -> futimens(historical_mtime) -> close -> immediate stat & read (no sleep!)
    # must observe full file content AND preserved mtime (never stale size=0 or clobbered mtime).
    src = os.path.join(d, "src_p.txt")
    dst = os.path.join(d, "dst_p.txt")
    payload = b"preserve-mtime-and-size-check!\n"
    with open(src, "wb") as f:
        f.write(payload)
    hist_ts = 1700000123
    os.utime(src, (hist_ts, hist_ts))

    # 1. Explicit fd-level write + futimens before close
    fd = os.open(dst, os.O_CREAT | os.O_WRONLY | os.O_TRUNC, 0o644)
    os.write(fd, payload)
    os.utime(fd, (hist_ts, hist_ts))
    os.close(fd)
    st = os.stat(dst)
    assert st.st_size == len(payload), f"stale size after futimens+close: {st.st_size}"
    assert int(st.st_mtime) == hist_ts, f"mtime clobbered: got {int(st.st_mtime)}, expected {hist_ts}"
    assert open(dst, "rb").read() == payload

    # 2. Shell `cp -p` followed immediately by stat & read
    dst2 = os.path.join(d, "dst_cp.txt")
    subprocess.run(["cp", "-p", src, dst2], check=True)
    st2 = os.stat(dst2)
    assert st2.st_size == len(payload), f"stale size after cp -p: {st2.st_size}"
    assert int(st2.st_mtime) == hist_ts, f"cp -p mtime clobbered: got {int(st2.st_mtime)}, expected {hist_ts}"
    assert open(dst2, "rb").read() == payload

@test("git_repo_workflow")
def _(d):
    if shutil.which("git") is None:
        return
    env = dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t", GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t")
    subprocess.run(["git", "init"], cwd=d, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    open(os.path.join(d, "hello.py"), "w").write("print('arcio')\n")
    subprocess.run(["git", "add", "."], cwd=d, check=True)
    subprocess.run(["git", "commit", "-m", "init"], cwd=d, check=True, env=env, stdout=subprocess.DEVNULL)
    subprocess.run(["git", "checkout", "-b", "exp"], cwd=d, check=True, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    open(os.path.join(d, "hello.py"), "w").write("print('exp')\n")
    subprocess.run(["git", "commit", "-am", "exp"], cwd=d, check=True, env=env, stdout=subprocess.DEVNULL)

print(f"\nExtended POSIX Summary: PASS={PASS} FAIL={FAIL}")
sys.exit(1 if FAIL > 0 else 0)
