#!/usr/bin/env python3
"""
Unit tests for wrap_lockfile.py

Tests file locking and atomic write functionality, including direct testing
of the FcntlFileLock implementation when fcntl is available.
"""

import unittest
import tempfile
import os
import sys
import time
import threading
import shutil

# Add parent directory to path to import ColDoc modules
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from wrap_lockfile import (
    mylockfile,
    myLockTimeout,
    mylockfile_exceptions,
    atomic_write_content_with_lock,
    atomic_write_no_lock,
    atomic_write_lock,
    open_modes_behaviour,
    LockTimeout,
    AlreadyLocked,
    LockFailed,
    HAVE_FCNTL,
)

# Import FcntlFileLock if it exists
if HAVE_FCNTL:
    from wrap_lockfile import FcntlFileLock


class TestFcntlFileLock(unittest.TestCase):
    """Test the FcntlFileLock implementation directly (only if fcntl available)."""

    @unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
    def setUp(self):
        """Create a temporary directory for test files."""
        self.test_dir = tempfile.mkdtemp(prefix='test_fcntl_lock_')
        self.test_file = os.path.join(self.test_dir, 'testfile.txt')

    @unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
    def tearDown(self):
        """Clean up temporary directory."""
        if os.path.exists(self.test_dir):
            shutil.rmtree(self.test_dir)

    @unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
    def test_fcntl_lock_creates_lockfile(self):
        """Test that FcntlFileLock creates a .lock file."""
        lock = FcntlFileLock(self.test_file)
        with lock:
            # Lock file should exist while locked
            lockfile_path = self.test_file + '.lock'
            self.assertTrue(os.path.exists(lockfile_path))

        # Lock file should be cleaned up after release
        self.assertFalse(os.path.exists(lockfile_path))

    @unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
    def test_fcntl_lock_basic_acquire_release(self):
        """Test basic FcntlFileLock acquisition and release."""
        lock = FcntlFileLock(self.test_file)
        with lock:
            # Should successfully acquire
            pass
        # Should successfully release

    @unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
    def test_fcntl_lock_timeout(self):
        """Test that FcntlFileLock respects timeout."""
        # Acquire lock in one thread
        lock1 = FcntlFileLock(self.test_file)
        lock1.__enter__()

        try:
            # Try to acquire with short timeout in same process
            lock2 = FcntlFileLock(self.test_file, timeout=0.1)
            start_time = time.time()

            with self.assertRaises(LockTimeout):
                lock2.__enter__()

            elapsed = time.time() - start_time
            # Should timeout around 0.1 seconds
            self.assertGreater(elapsed, 0.05)
            self.assertLess(elapsed, 0.5)

        finally:
            # Release first lock
            lock1.__exit__(None, None, None)

    @unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
    def test_fcntl_lock_concurrent_access(self):
        """Test that FcntlFileLock properly serializes concurrent access."""
        results = []

        def lock_and_append(value, hold_time=0.05):
            """Acquire lock, append to results, hold briefly, release."""
            lock = FcntlFileLock(self.test_file, timeout=2)
            with lock:
                results.append('acquired_%d' % value)
                time.sleep(hold_time)
                results.append('releasing_%d' % value)

        # Start multiple threads
        threads = []
        for i in range(3):
            t = threading.Thread(target=lock_and_append, args=(i,))
            threads.append(t)
            t.start()

        # Wait for all threads
        for t in threads:
            t.join(timeout=5)

        # Verify results show proper serialization
        # Each acquire should be followed by its release before next acquire
        self.assertEqual(len(results), 6)  # 3 acquires + 3 releases

        # Check that releases happen in order
        for i in range(3):
            acquire_idx = results.index('acquired_%d' % i)
            release_idx = results.index('releasing_%d' % i)
            self.assertLess(acquire_idx, release_idx)

    @unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
    def test_fcntl_lock_cleans_up_on_exception(self):
        """Test that FcntlFileLock cleans up .lock file even on exception."""
        lockfile_path = self.test_file + '.lock'

        class TestException(Exception):
            pass

        lock = FcntlFileLock(self.test_file)
        try:
            with lock:
                self.assertTrue(os.path.exists(lockfile_path))
                raise TestException("test error")
        except TestException:
            pass  # Expected

        # Lock file should be cleaned up
        self.assertFalse(os.path.exists(lockfile_path))

    @unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
    def test_fcntl_lock_no_timeout_waits(self):
        """Test that FcntlFileLock without timeout waits indefinitely."""
        lock_acquired = threading.Event()
        lock_released = threading.Event()

        def hold_lock_briefly():
            """Hold lock for short time."""
            lock1 = FcntlFileLock(self.test_file)
            with lock1:
                lock_acquired.set()
                lock_released.wait(timeout=0.2)  # Hold for up to 0.2s

        def wait_for_lock():
            """Wait for lock without timeout."""
            lock_acquired.wait(timeout=1)  # Wait for first lock
            lock2 = FcntlFileLock(self.test_file)  # No timeout
            with lock2:
                pass  # Should eventually acquire

        t1 = threading.Thread(target=hold_lock_briefly)
        t2 = threading.Thread(target=wait_for_lock)

        t1.start()
        t2.start()

        # Release first lock after short delay
        time.sleep(0.1)
        lock_released.set()

        t1.join(timeout=2)
        t2.join(timeout=2)

        # Both threads should complete successfully
        self.assertFalse(t1.is_alive())
        self.assertFalse(t2.is_alive())


class TestAtomicWriteWithLock(unittest.TestCase):
    """Test the atomic_write_content_with_lock function."""

    def setUp(self):
        """Create a temporary directory for test files."""
        self.test_dir = tempfile.mkdtemp(prefix='test_atomic_write_')
        self.test_file = os.path.join(self.test_dir, 'testfile.txt')

    def tearDown(self):
        """Clean up temporary directory."""
        if os.path.exists(self.test_dir):
            shutil.rmtree(self.test_dir)

    def test_atomic_write_creates_file(self):
        """Test that atomic write creates a new file."""
        content = "Hello, World!"
        atomic_write_content_with_lock(self.test_file, content)

        self.assertTrue(os.path.exists(self.test_file))
        with open(self.test_file, 'r') as f:
            result = f.read()
        self.assertEqual(result, content)

    def test_atomic_write_overwrites_file(self):
        """Test that atomic write properly overwrites existing file."""
        # Create initial file
        with open(self.test_file, 'w') as f:
            f.write("initial content")

        # Overwrite with atomic write
        new_content = "new content"
        atomic_write_content_with_lock(self.test_file, new_content)

        # Verify content was replaced
        with open(self.test_file, 'r') as f:
            result = f.read()
        self.assertEqual(result, new_content)

    def test_atomic_write_with_bytes(self):
        """Test that atomic write works with bytes."""
        content = b"binary content \x00\x01\x02"
        atomic_write_content_with_lock(self.test_file, content)

        self.assertTrue(os.path.exists(self.test_file))
        with open(self.test_file, 'rb') as f:
            result = f.read()
        self.assertEqual(result, content)

    def test_atomic_write_no_temp_file_left_on_success(self):
        """Test that temporary file is cleaned up on success."""
        content = "test content"
        temp_file = self.test_file + '~~'

        atomic_write_content_with_lock(self.test_file, content)

        # Temp file should not exist
        self.assertFalse(os.path.exists(temp_file))
        # Target file should exist
        self.assertTrue(os.path.exists(self.test_file))

    def test_atomic_write_custom_temp_suffix(self):
        """Test atomic write with custom temp suffix."""
        content = "test content"
        custom_suffix = '.tmp'

        atomic_write_content_with_lock(self.test_file, content, temp_suffix=custom_suffix)

        # Custom temp file should not exist
        self.assertFalse(os.path.exists(self.test_file + custom_suffix))
        # Target file should exist
        self.assertTrue(os.path.exists(self.test_file))

    def test_atomic_write_without_lock(self):
        """Test atomic write with locking disabled."""
        content = "test content"
        atomic_write_content_with_lock(self.test_file, content, use_lock=False)

        self.assertTrue(os.path.exists(self.test_file))
        with open(self.test_file, 'r') as f:
            result = f.read()
        self.assertEqual(result, content)

    def test_atomic_write_concurrent_writes(self):
        """Test that concurrent atomic writes don't corrupt the file."""
        num_threads = 5
        writes_per_thread = 10

        def writer(thread_id):
            """Write multiple times with unique content."""
            for i in range(writes_per_thread):
                content = "thread_%d_write_%d" % (thread_id, i)
                atomic_write_content_with_lock(self.test_file, content, timeout=5)
                time.sleep(0.001)

        # Start multiple writer threads
        threads = []
        for tid in range(num_threads):
            t = threading.Thread(target=writer, args=(tid,))
            threads.append(t)
            t.start()

        # Wait for all threads
        for t in threads:
            t.join(timeout=10)

        # File should exist and contain valid content
        self.assertTrue(os.path.exists(self.test_file))
        with open(self.test_file, 'r') as f:
            final_content = f.read()

        # Final content should match pattern from one of the writes
        self.assertTrue(final_content.startswith('thread_'))
        self.assertIn('_write_', final_content)

    def test_atomic_write_temp_file_cleanup_on_failure(self):
        """Test that temporary file is cleaned up even on write failure."""
        # Use a non-existent parent directory to cause write failure
        # This avoids permission issues with lockfile library
        nonexistent_dir = os.path.join(self.test_dir, 'nonexistent', 'subdir')
        nonexistent_file = os.path.join(nonexistent_dir, 'file.txt')
        temp_file = nonexistent_file + '~~'

        # Try to write without locking (lockfile can't be created in nonexistent dir)
        with self.assertRaises((IOError, OSError, FileNotFoundError)):
            atomic_write_content_with_lock(nonexistent_file, "content", use_lock=False)

        # Temp file should not exist (cleanup should happen even on failure)
        self.assertFalse(os.path.exists(temp_file))

    @unittest.skipIf(sys.platform.startswith('win'), "Symlink test requires Unix-like system")
    def test_atomic_write_symlink_preserved(self):
        """Test that atomic_write_content_with_lock preserves symlinks."""
        # Create a subdirectory for the target file
        subdir = os.path.join(self.test_dir, 'subdir')
        os.makedirs(subdir)

        # Create the actual target file in the subdirectory
        target_file = os.path.join(subdir, 'target.txt')
        with open(target_file, 'w') as f:
            f.write('original content')

        # Create a symlink in the parent directory pointing to the target
        symlink_path = os.path.join(self.test_dir, 'symlink.txt')
        os.symlink(target_file, symlink_path)

        # Verify symlink exists
        self.assertTrue(os.path.islink(symlink_path))
        self.assertEqual(os.readlink(symlink_path), target_file)

        # Write through the symlink using atomic_write_content_with_lock
        atomic_write_content_with_lock(symlink_path, "updated via function", use_lock=True)

        # Verify symlink is still a symlink (not replaced with regular file)
        self.assertTrue(os.path.islink(symlink_path),
                       "Symlink should be preserved, not replaced with regular file")

        # Verify symlink still points to the same target
        self.assertEqual(os.readlink(symlink_path), target_file)

        # Verify content was updated in the target file
        with open(target_file, 'r') as f:
            self.assertEqual(f.read(), 'updated via function')

        # Verify reading through symlink works
        with open(symlink_path, 'r') as f:
            self.assertEqual(f.read(), 'updated via function')

        # Verify no temp files left in subdirectory
        remaining_files = os.listdir(subdir)
        self.assertEqual(remaining_files, ['target.txt'],
                        f"Only target.txt should remain in subdir, found: {remaining_files}")

    def test_reject_directory(self):
        """Test that atomic_write_content_with_lock rejects directories."""
        # Create a directory
        dir_path = os.path.join(self.test_dir, 'testdir')
        os.makedirs(dir_path)

        # Should fail when trying to resolve/open directory
        with self.assertRaises((RuntimeError, OSError, IOError, IsADirectoryError)):
            atomic_write_content_with_lock(dir_path, "should not work", use_lock=True)

    @unittest.skipIf(sys.platform.startswith('win'), "Unix socket test requires Unix-like system")
    def test_reject_unix_socket(self):
        """Test that atomic_write_content_with_lock rejects Unix sockets."""
        import socket

        # Create a Unix socket
        socket_path = os.path.join(self.test_dir, 'test.sock')
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            try:
                sock.bind(socket_path)
            except PermissionError as exc:
                self.skipTest(f"Cannot create Unix socket in test dir: {exc}")

            # Should fail when trying to open socket for writing
            with self.assertRaises((RuntimeError, OSError, IOError)):
                atomic_write_content_with_lock(socket_path, "should not work", use_lock=True)

        finally:
            sock.close()
            if os.path.exists(socket_path):
                os.unlink(socket_path)

    @unittest.skipIf(sys.platform.startswith('win'), "File permissions test requires Unix-like system")
    def test_preserves_permissions_string_content(self):
        """Test that atomic_write_content_with_lock preserves file permissions with string content."""
        # Create a file with specific permissions
        with open(self.test_file, 'w') as f:
            f.write('initial content')

        # Set specific permissions (e.g., 0o644 - rw-r--r--)
        os.chmod(self.test_file, 0o644)
        original_mode = os.stat(self.test_file).st_mode

        # Write using atomic_write_content_with_lock
        atomic_write_content_with_lock(self.test_file, 'updated content', use_lock=True)

        # Check that permissions are preserved
        new_mode = os.stat(self.test_file).st_mode
        self.assertEqual(original_mode, new_mode,
                        f"File permissions changed from {oct(original_mode)} to {oct(new_mode)}")

    @unittest.skipIf(sys.platform.startswith('win'), "File permissions test requires Unix-like system")
    def test_preserves_permissions_binary_content(self):
        """Test that atomic_write_content_with_lock preserves file permissions with binary content."""
        # Create a file with specific permissions
        with open(self.test_file, 'wb') as f:
            f.write(b'initial binary content')

        # Set specific permissions (e.g., 0o600 - rw-------)
        os.chmod(self.test_file, 0o600)
        original_mode = os.stat(self.test_file).st_mode

        # Write using atomic_write_content_with_lock with binary content
        atomic_write_content_with_lock(self.test_file, b'updated binary content', use_lock=True)

        # Check that permissions are preserved
        new_mode = os.stat(self.test_file).st_mode
        self.assertEqual(original_mode, new_mode,
                        f"File permissions changed from {oct(original_mode)} to {oct(new_mode)}")

    def test_append_mode_not_supported(self):
        """Test that atomic_write_content_with_lock does not support append mode (it's a simple content replacement function)."""
        # Note: atomic_write_content_with_lock is designed to replace file content,
        # not append to it. For append operations, use atomic_write_no_lock or
        # atomic_write_lock with mode='a'.

        # This test documents the expected behavior
        with open(self.test_file, 'w') as f:
            f.write('initial content')

        # atomic_write_content_with_lock replaces content (no append mode parameter)
        atomic_write_content_with_lock(self.test_file, 'new content', use_lock=True)

        with open(self.test_file, 'r') as f:
            content = f.read()

        # Content is replaced, not appended
        self.assertEqual(content, 'new content')
        self.assertNotIn('initial content', content)


class TestLockExceptions(unittest.TestCase):
    """Test lock exception types."""

    def test_exception_types_exist(self):
        """Test that all exception types are defined."""
        self.assertIsNotNone(LockTimeout)
        self.assertIsNotNone(AlreadyLocked)
        self.assertIsNotNone(LockFailed)
        self.assertIsNotNone(myLockTimeout)

    def test_exception_hierarchy(self):
        """Test that exception types are proper exceptions."""
        self.assertTrue(issubclass(LockTimeout, Exception))
        self.assertTrue(issubclass(AlreadyLocked, Exception))
        self.assertTrue(issubclass(LockFailed, Exception))

    def test_mylockfile_exceptions_is_tuple(self):
        """Test that mylockfile_exceptions is a tuple."""
        self.assertIsInstance(mylockfile_exceptions, tuple)


class TestMyLockfileInterface(unittest.TestCase):
    """Test the mylockfile public interface."""

    def test_mylockfile_is_callable(self):
        """Test that mylockfile is a callable (class or function)."""
        self.assertTrue(callable(mylockfile))

    def test_mylockfile_returns_context_manager(self):
        """Test that mylockfile returns a context manager."""
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp_path = tmp.name

        try:
            lock = mylockfile(tmp_path)
            # Should have __enter__ and __exit__ methods
            self.assertTrue(hasattr(lock, '__enter__'))
            self.assertTrue(hasattr(lock, '__exit__'))
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)

    def test_mylockfile_basic_usage(self):
        """Test basic usage of mylockfile."""
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            tmp_path = tmp.name

        try:
            # Should work regardless of implementation
            with mylockfile(tmp_path):
                pass
        finally:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)


_FAKE_LOCKFILE_MODULE = '''
"a fake `lockfile` library: like LinkLockFile, a lock of a dead process stays"
import os, time
class LockTimeout(Exception): pass
class AlreadyLocked(Exception): pass
class LockFailed(Exception): pass
class FileLock:
    def __init__(self, path, timeout=None):
        self.lock_file = path + '.lock'
        self.timeout = timeout
    def __enter__(self):
        start = time.time()
        while True:
            try:
                os.close(os.open(self.lock_file, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
                return self
            except FileExistsError:
                if self.timeout is not None and time.time() - start >= self.timeout:
                    raise LockTimeout(self.lock_file)
                time.sleep(0.01)
    def __exit__(self, *k):
        os.unlink(self.lock_file)
'''

_DIE_HOLDING_LOCK = '''
import os, sys
sys.path[:0] = [sys.argv[1], sys.argv[2]]
from wrap_lockfile import mylockfile
lock = mylockfile(sys.argv[3])
lock.__enter__()
# the process dies while holding the lock (killed by Apache, a reboot...)
os._exit(0)
'''

_TRY_LOCK = '''
import sys
sys.path[:0] = [sys.argv[1], sys.argv[2]]
import wrap_lockfile
print(wrap_lockfile.mylockfile.__name__)
try:
    with wrap_lockfile.mylockfile(sys.argv[3], timeout=1):
        print('acquired')
except wrap_lockfile.mylockfile_exceptions as E:
    print('timeout', type(E).__name__)
'''


@unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
class TestLockOfDeadProcess(unittest.TestCase):
    """The lock of a process that died is not held any more, even if
    the `lockfile` library is installed (on the EDB portal its stale
    `.lock` blocked the autostart of coldoc_tasks for weeks)."""

    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.fake_dir = os.path.join(self.test_dir, 'fake_lib')
        os.mkdir(self.fake_dir)
        with open(os.path.join(self.fake_dir, 'lockfile.py'), 'w') as f:
            f.write(_FAKE_LOCKFILE_MODULE)
        self.target = os.path.join(self.test_dir, 'target')
        self.srcdir = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def _run(self, script):
        import subprocess
        p = subprocess.run([sys.executable, '-c', script, self.fake_dir, self.srcdir, self.target],
                           capture_output=True, text=True, timeout=60)
        self.assertEqual(p.returncode, 0, p.stderr)
        return p.stdout.split()

    def test_flock_is_preferred_to_lockfile(self):
        out = self._run(_TRY_LOCK)
        self.assertEqual(out[0], 'FcntlFileLock')

    def test_lock_of_dead_process(self):
        self._run(_DIE_HOLDING_LOCK)
        out = self._run(_TRY_LOCK)
        self.assertEqual(out[1:], ['acquired'], out)


@unittest.skipUnless(HAVE_FCNTL, "fcntl not available")
class TestFcntlUnlinkRace(unittest.TestCase):
    """The `.lock` file is removed on release: a waiter that locked the
    removed file must not hold the lock together with a newcomer, that
    creates a new `.lock` file (a `flock` lock belongs to an inode)."""

    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.target = os.path.join(self.test_dir, 'target')

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_no_two_holders(self):
        holders = []
        guard = threading.Lock()
        acquired = threading.Event()
        release = threading.Event()
        def waiter():
            with FcntlFileLock(self.target):
                with guard:
                    holders.append('waiter')
                acquired.set()
                release.wait(10)
                with guard:
                    holders.remove('waiter')
        first = FcntlFileLock(self.target)
        first.__enter__()
        t = threading.Thread(target=waiter)
        t.start()
        # let the waiter open the `.lock` file and block in flock
        time.sleep(0.3)
        first.__exit__(None, None, None)
        self.assertTrue(acquired.wait(10))
        newcomer_got_it = False
        try:
            with FcntlFileLock(self.target, timeout=0.3):
                with guard:
                    newcomer_got_it = bool(holders)
        except LockTimeout:
            pass
        finally:
            release.set()
            t.join(10)
        self.assertFalse(newcomer_got_it, 'two processes held the lock at the same time')
        self.assertFalse(os.path.exists(self.target + '.lock'))


class TestAtomicWriteNoLock(unittest.TestCase):
    """Test the atomic_write_no_lock context manager."""

    def setUp(self):
        """Create a temporary directory for test files."""
        self.test_dir = tempfile.mkdtemp(prefix='test_atomic_no_lock_')
        self.test_file = os.path.join(self.test_dir, 'testfile.txt')

    def tearDown(self):
        """Clean up temporary directory."""
        if os.path.exists(self.test_dir):
            shutil.rmtree(self.test_dir)

    def test_basic_write(self):
        """Test basic file writing."""
        with atomic_write_no_lock(self.test_file) as f:
            f.write('Hello, World!')

        self.assertTrue(os.path.exists(self.test_file))
        with open(self.test_file, 'r') as f:
            self.assertEqual(f.read(), 'Hello, World!')

    def test_binary_write(self):
        """Test binary mode writing."""
        content = b'\x00\x01\x02\xff\xfe'
        with atomic_write_no_lock(self.test_file, mode='wb') as f:
            f.write(content)

        with open(self.test_file, 'rb') as f:
            self.assertEqual(f.read(), content)

    def test_overwrite_existing(self):
        """Test overwriting an existing file."""
        # Create initial file
        with open(self.test_file, 'w') as f:
            f.write('original')

        # Overwrite with atomic_write_no_lock
        with atomic_write_no_lock(self.test_file) as f:
            f.write('updated')

        with open(self.test_file, 'r') as f:
            self.assertEqual(f.read(), 'updated')

    def test_temp_file_cleaned_up_on_success(self):
        """Test that temporary file is removed after successful write."""
        with atomic_write_no_lock(self.test_file) as f:
            f.write('test')

        # Check no .tmp files remain
        temp_files = [f for f in os.listdir(self.test_dir) if '.tmp' in f]
        self.assertEqual(len(temp_files), 0)

    def test_temp_file_cleaned_up_on_exception(self):
        """Test that temporary file is removed even on exception."""
        class TestException(Exception):
            pass

        try:
            with atomic_write_no_lock(self.test_file) as f:
                f.write('test')
                raise TestException('deliberate error')
        except TestException:
            pass

        # Target file should not exist
        self.assertFalse(os.path.exists(self.test_file))

        # No temp files should remain
        temp_files = [f for f in os.listdir(self.test_dir) if '.tmp' in f]
        self.assertEqual(len(temp_files), 0)

    def test_encoding_parameters(self):
        """Test that encoding parameters work correctly."""
        with atomic_write_no_lock(self.test_file, encoding='utf-8') as f:
            f.write('Hello 世界 🌍')

        with open(self.test_file, 'r', encoding='utf-8') as f:
            self.assertEqual(f.read(), 'Hello 世界 🌍')

    @unittest.skipIf(sys.platform.startswith('win'), "Symlink test requires Unix-like system")
    def test_symlink_preserved(self):
        """Test that symlinks are preserved and temp files created in target directory."""
        # Create a subdirectory for the target file
        subdir = os.path.join(self.test_dir, 'subdir')
        os.makedirs(subdir)

        # Create the actual target file in the subdirectory
        target_file = os.path.join(subdir, 'target.txt')
        with open(target_file, 'w') as f:
            f.write('original content')

        # Create a symlink in the parent directory pointing to the target
        symlink_path = os.path.join(self.test_dir, 'symlink.txt')
        os.symlink(target_file, symlink_path)

        # Verify symlink exists
        self.assertTrue(os.path.islink(symlink_path))
        self.assertEqual(os.readlink(symlink_path), target_file)

        # Track temp files created during the write
        temp_files_found = []

        # Write through the symlink
        with atomic_write_no_lock(symlink_path) as f:
            # Check that temp file is created in the subdirectory, not parent
            temp_filename = f.name
            temp_files_found.append(temp_filename)
            # (the real directory: e.g. on macOS the temporary dir is under a symlink)
            self.assertTrue(temp_filename.startswith(os.path.realpath(subdir)),
                          f"Temp file {temp_filename} should be in {subdir}")
            f.write('updated content')

        # Verify symlink is still a symlink (not replaced with regular file)
        self.assertTrue(os.path.islink(symlink_path),
                       "Symlink should be preserved, not replaced with regular file")

        # Verify symlink still points to the same target
        self.assertEqual(os.readlink(symlink_path), target_file)

        # Verify content was updated in the target file
        with open(target_file, 'r') as f:
            self.assertEqual(f.read(), 'updated content')

        # Verify reading through symlink works
        with open(symlink_path, 'r') as f:
            self.assertEqual(f.read(), 'updated content')

        # Verify no temp files left in subdirectory
        remaining_files = os.listdir(subdir)
        self.assertEqual(remaining_files, ['target.txt'],
                        f"Only target.txt should remain in subdir, found: {remaining_files}")

    def test_reject_directory(self):
        """Test that atomic_write_no_lock rejects directories."""
        # Create a directory
        dir_path = os.path.join(self.test_dir, 'testdir')
        os.makedirs(dir_path)

        # Should raise RuntimeError for directory
        with self.assertRaises(RuntimeError) as context:
            with atomic_write_no_lock(dir_path) as f:
                f.write('should not work')

        self.assertIn('Works only on files', str(context.exception))

    @unittest.skipIf(sys.platform.startswith('win'), "Unix socket test requires Unix-like system")
    def test_reject_unix_socket(self):
        """Test that atomic_write_no_lock rejects Unix sockets."""
        import socket

        # Create a Unix socket
        socket_path = os.path.join(self.test_dir, 'test.sock')
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            try:
                sock.bind(socket_path)
            except PermissionError as exc:
                self.skipTest(f"Cannot create Unix socket in test dir: {exc}")

            # Should raise RuntimeError for socket
            with self.assertRaises(RuntimeError) as context:
                with atomic_write_no_lock(socket_path) as f:
                    f.write('should not work')

            self.assertIn('Works only on files', str(context.exception))

        finally:
            sock.close()
            if os.path.exists(socket_path):
                os.unlink(socket_path)

    @unittest.skipIf(sys.platform.startswith('win'), "File permissions test requires Unix-like system")
    def test_preserves_permissions_mode_w(self):
        """Test that atomic_write_no_lock preserves file permissions with mode='w'."""
        # Create a file with specific permissions
        with open(self.test_file, 'w') as f:
            f.write('initial content')

        # Set specific permissions (e.g., 0o644 - rw-r--r--)
        os.chmod(self.test_file, 0o644)
        original_mode = os.stat(self.test_file).st_mode

        # Write using atomic_write_no_lock with mode='w'
        with atomic_write_no_lock(self.test_file, mode='w') as f:
            f.write('updated content')

        # Check that permissions are preserved
        new_mode = os.stat(self.test_file).st_mode
        self.assertEqual(original_mode, new_mode,
                        f"File permissions changed from {oct(original_mode)} to {oct(new_mode)}")

    @unittest.skipIf(sys.platform.startswith('win'), "File permissions test requires Unix-like system")
    def test_preserves_permissions_mode_a(self):
        """Test that atomic_write_no_lock preserves file permissions with mode='a'."""
        # Create a file with specific permissions
        with open(self.test_file, 'w') as f:
            f.write('initial content\n')

        # Set specific permissions (e.g., 0o600 - rw-------)
        os.chmod(self.test_file, 0o600)
        original_mode = os.stat(self.test_file).st_mode

        # Write using atomic_write_no_lock with mode='a' (uses copy path)
        with atomic_write_no_lock(self.test_file, mode='a') as f:
            f.write('appended content\n')

        # Check that permissions are preserved
        new_mode = os.stat(self.test_file).st_mode
        self.assertEqual(original_mode, new_mode,
                        f"File permissions changed from {oct(original_mode)} to {oct(new_mode)}")

        # Verify content was actually appended
        with open(self.test_file, 'r') as f:
            content = f.read()
            self.assertIn('initial content', content)
            self.assertIn('appended content', content)


class TestAtomicWriteLock(unittest.TestCase):
    """Test the atomic_write_lock context manager."""

    def setUp(self):
        """Create a temporary directory for test files."""
        self.test_dir = tempfile.mkdtemp(prefix='test_atomic_lock_')
        self.test_file = os.path.join(self.test_dir, 'testfile.txt')

    def tearDown(self):
        """Clean up temporary directory."""
        if os.path.exists(self.test_dir):
            shutil.rmtree(self.test_dir)

    def test_basic_write(self):
        """Test basic file writing with locking."""
        with atomic_write_lock(self.test_file) as f:
            f.write('Hello, World!')

        self.assertTrue(os.path.exists(self.test_file))
        with open(self.test_file, 'r') as f:
            self.assertEqual(f.read(), 'Hello, World!')

    def test_binary_write(self):
        """Test binary mode writing with locking."""
        content = b'\x00\x01\x02\xff\xfe'
        with atomic_write_lock(self.test_file, mode='wb') as f:
            f.write(content)

        with open(self.test_file, 'rb') as f:
            self.assertEqual(f.read(), content)

    def test_overwrite_existing(self):
        """Test overwriting an existing file."""
        # Create initial file
        with open(self.test_file, 'w') as f:
            f.write('original')

        # Overwrite with atomic_write_lock
        with atomic_write_lock(self.test_file) as f:
            f.write('updated')

        with open(self.test_file, 'r') as f:
            self.assertEqual(f.read(), 'updated')

    def test_lock_acquired_and_released(self):
        """Test that lock is properly acquired and released."""
        with atomic_write_lock(self.test_file) as f:
            f.write('test')
            # Lock should be held here

        # After context exit, lock should be released
        # We should be able to acquire it again immediately
        with atomic_write_lock(self.test_file) as f:
            f.write('test2')

    def test_concurrent_writes_serialized(self):
        """Test that concurrent writes are properly serialized by the lock."""
        results = []

        def writer(thread_id, hold_time=0.05):
            """Write to file and record timing."""
            with atomic_write_lock(self.test_file, lock_timeout=5) as f:
                results.append('start_%d' % thread_id)
                f.write('thread_%d' % thread_id)
                time.sleep(hold_time)
                results.append('end_%d' % thread_id)

        # Start multiple threads
        threads = []
        for i in range(3):
            t = threading.Thread(target=writer, args=(i,))
            threads.append(t)
            t.start()

        # Wait for all threads
        for t in threads:
            t.join(timeout=10)

        # Each start should be followed by its end before next start
        self.assertEqual(len(results), 6)
        for i in range(3):
            start_idx = results.index('start_%d' % i)
            end_idx = results.index('end_%d' % i)
            self.assertLess(start_idx, end_idx)

    def test_temp_file_cleaned_up_on_success(self):
        """Test that temporary file is removed after successful write."""
        with atomic_write_lock(self.test_file) as f:
            f.write('test')

        # Check no .tmp files remain
        temp_files = [f for f in os.listdir(self.test_dir) if '.tmp' in f]
        self.assertEqual(len(temp_files), 0)

    def test_temp_file_cleaned_up_on_exception(self):
        """Test that temporary file is removed even on exception."""
        class TestException(Exception):
            pass

        try:
            with atomic_write_lock(self.test_file) as f:
                f.write('test')
                raise TestException('deliberate error')
        except TestException:
            pass

        # Target file should not exist
        self.assertFalse(os.path.exists(self.test_file))

        # No temp files should remain
        temp_files = [f for f in os.listdir(self.test_dir) if '.tmp' in f]
        self.assertEqual(len(temp_files), 0)

    def test_lock_released_on_exception(self):
        """Test that lock is released even when exception occurs."""
        class TestException(Exception):
            pass

        try:
            with atomic_write_lock(self.test_file) as f:
                f.write('test')
                raise TestException('deliberate error')
        except TestException:
            pass

        # Lock should be released - we should be able to acquire it again
        with atomic_write_lock(self.test_file) as f:
            f.write('after error')

        with open(self.test_file, 'r') as f:
            self.assertEqual(f.read(), 'after error')

    def test_lock_timeout(self):
        """Test that lock timeout works."""
        lock_acquired = threading.Event()
        exception_raised = [False]

        def hold_lock():
            """Hold lock for a while."""
            try:
                with atomic_write_lock(self.test_file, lock_timeout=10) as f:
                    lock_acquired.set()
                    f.write('holding lock')
                    time.sleep(0.3)  # Hold lock for a while
            except Exception:
                pass

        def try_acquire_with_timeout():
            """Try to acquire lock with short timeout."""
            try:
                lock_acquired.wait(timeout=1)  # Wait for first lock
                with atomic_write_lock(self.test_file, lock_timeout=0.1) as f:
                    f.write('should not get here')
            except Exception as e:
                # Catch any lock-related exception
                exception_raised[0] = True

        t1 = threading.Thread(target=hold_lock)
        t2 = threading.Thread(target=try_acquire_with_timeout)

        t1.start()
        t2.start()

        t1.join(timeout=2)
        t2.join(timeout=2)

        # The second thread should have raised an exception
        self.assertTrue(exception_raised[0], "Expected lock timeout exception was not raised")

    def test_encoding_parameters(self):
        """Test that encoding parameters work correctly."""
        with atomic_write_lock(self.test_file, encoding='utf-8') as f:
            f.write('Hello 世界 🌍')

        with open(self.test_file, 'r', encoding='utf-8') as f:
            self.assertEqual(f.read(), 'Hello 世界 🌍')

    @unittest.skipIf(sys.platform.startswith('win'), "Symlink test requires Unix-like system")
    def test_symlink_preserved_with_lock(self):
        """Test that symlinks are preserved with locking and temp files created in target directory."""
        # Create a subdirectory for the target file
        subdir = os.path.join(self.test_dir, 'subdir')
        os.makedirs(subdir)

        # Create the actual target file in the subdirectory
        target_file = os.path.join(subdir, 'target.txt')
        with open(target_file, 'w') as f:
            f.write('original content')

        # Create a symlink in the parent directory pointing to the target
        symlink_path = os.path.join(self.test_dir, 'symlink.txt')
        os.symlink(target_file, symlink_path)

        # Verify symlink exists
        self.assertTrue(os.path.islink(symlink_path))
        self.assertEqual(os.readlink(symlink_path), target_file)

        # Write through the symlink with locking
        with atomic_write_lock(symlink_path) as f:
            # Check that temp file is created in the subdirectory, not parent
            temp_filename = f.name
            # (the real directory: e.g. on macOS the temporary dir is under a symlink)
            self.assertTrue(temp_filename.startswith(os.path.realpath(subdir)),
                          f"Temp file {temp_filename} should be in {subdir}")
            f.write('updated with lock')

        # Verify symlink is still a symlink (not replaced with regular file)
        self.assertTrue(os.path.islink(symlink_path),
                       "Symlink should be preserved, not replaced with regular file")

        # Verify symlink still points to the same target
        self.assertEqual(os.readlink(symlink_path), target_file)

        # Verify content was updated in the target file
        with open(target_file, 'r') as f:
            self.assertEqual(f.read(), 'updated with lock')

        # Verify reading through symlink works
        with open(symlink_path, 'r') as f:
            self.assertEqual(f.read(), 'updated with lock')

        # Verify no temp files left in subdirectory
        remaining_files = os.listdir(subdir)
        self.assertEqual(remaining_files, ['target.txt'],
                        f"Only target.txt should remain in subdir, found: {remaining_files}")

    def test_reject_directory(self):
        """Test that atomic_write_lock rejects directories."""
        # Create a directory
        dir_path = os.path.join(self.test_dir, 'testdir')
        os.makedirs(dir_path)

        # Should raise RuntimeError for directory
        with self.assertRaises(RuntimeError) as context:
            with atomic_write_lock(dir_path) as f:
                f.write('should not work')

        self.assertIn('Works only on files', str(context.exception))

    @unittest.skipIf(sys.platform.startswith('win'), "Unix socket test requires Unix-like system")
    def test_reject_unix_socket(self):
        """Test that atomic_write_lock rejects Unix sockets."""
        import socket

        # Create a Unix socket
        socket_path = os.path.join(self.test_dir, 'test.sock')
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        try:
            try:
                sock.bind(socket_path)
            except PermissionError as exc:
                self.skipTest(f"Cannot create Unix socket in test dir: {exc}")

            # Should raise RuntimeError for socket
            with self.assertRaises(RuntimeError) as context:
                with atomic_write_lock(socket_path) as f:
                    f.write('should not work')

            self.assertIn('Works only on files', str(context.exception))

        finally:
            sock.close()
            if os.path.exists(socket_path):
                os.unlink(socket_path)

    @unittest.skipIf(sys.platform.startswith('win'), "File permissions test requires Unix-like system")
    def test_preserves_permissions_mode_w(self):
        """Test that atomic_write_lock preserves file permissions with mode='w'."""
        # Create a file with specific permissions
        with open(self.test_file, 'w') as f:
            f.write('initial content')

        # Set specific permissions (e.g., 0o644 - rw-r--r--)
        os.chmod(self.test_file, 0o644)
        original_mode = os.stat(self.test_file).st_mode

        # Write using atomic_write_lock with mode='w'
        with atomic_write_lock(self.test_file, mode='w') as f:
            f.write('updated content')

        # Check that permissions are preserved
        new_mode = os.stat(self.test_file).st_mode
        self.assertEqual(original_mode, new_mode,
                        f"File permissions changed from {oct(original_mode)} to {oct(new_mode)}")

    @unittest.skipIf(sys.platform.startswith('win'), "File permissions test requires Unix-like system")
    def test_preserves_permissions_mode_a(self):
        """Test that atomic_write_lock preserves file permissions with mode='a'."""
        # Create a file with specific permissions
        with open(self.test_file, 'w') as f:
            f.write('initial content\n')

        # Set specific permissions (e.g., 0o600 - rw-------)
        os.chmod(self.test_file, 0o600)
        original_mode = os.stat(self.test_file).st_mode

        # Write using atomic_write_lock with mode='a' (uses copy path)
        with atomic_write_lock(self.test_file, mode='a') as f:
            f.write('appended content\n')

        # Check that permissions are preserved
        new_mode = os.stat(self.test_file).st_mode
        self.assertEqual(original_mode, new_mode,
                        f"File permissions changed from {oct(original_mode)} to {oct(new_mode)}")

        # Verify content was actually appended
        with open(self.test_file, 'r') as f:
            content = f.read()
            self.assertIn('initial content', content)
            self.assertIn('appended content', content)

    @unittest.skipIf(sys.platform.startswith('win'), "Requires Unix-style symlinks and permissions")
    def test_modes_through_readonly_symlink(self):
        """Test various modes when writing through a symlink inside a read-only directory."""
        ro_dir = os.path.join(self.test_dir, 'RO')
        rw_dir = os.path.join(self.test_dir, 'RW')
        os.makedirs(ro_dir)
        os.makedirs(rw_dir)

        symlink_path = os.path.join(ro_dir, 'symlink')
        target_path = os.path.join(rw_dir, 'afile')
        # Use a relative link so the RO directory never needs to be writable
        os.symlink(os.path.join('..', 'RW', 'afile'), symlink_path)

        os.chmod(ro_dir, 0o555)
        try:
            if os.path.exists(target_path):
                os.unlink(target_path)

            # Mode 'w' should create the target even though the symlink's parent is read-only.
            with atomic_write_lock(symlink_path, mode='w') as f:
                f.write('alpha')
            with open(target_path, 'r') as f:
                self.assertEqual(f.read(), 'alpha')

            # Mode 'w+' should truncate and allow reading.
            with atomic_write_lock(symlink_path, mode='w+') as f:
                f.write('omega')
                f.seek(0)
                self.assertEqual(f.read(), 'omega')
            with open(target_path, 'r') as f:
                self.assertEqual(f.read(), 'omega')

            # Mode 'a' appends when the target exists.
            with atomic_write_lock(symlink_path, mode='a') as f:
                f.write('\nbeta')
            with open(target_path, 'r') as f:
                self.assertEqual(f.read(), 'omega\nbeta')

            # Mode 'r+' reads existing content and can rewrite it.
            with atomic_write_lock(symlink_path, mode='r+') as f:
                self.assertEqual(f.read(), 'omega\nbeta')
                f.seek(0)
                f.write('gamma')
                f.truncate()
            with open(target_path, 'r') as f:
                self.assertEqual(f.read(), 'gamma')

            # Removing the target makes 'r+' fail with FileNotFoundError.
            os.unlink(target_path)
            with self.assertRaises(FileNotFoundError):
                with atomic_write_lock(symlink_path, mode='r+'):
                    pass

            # Mode 'a' should recreate the missing target.
            with atomic_write_lock(symlink_path, mode='a') as f:
                f.write('delta')
            with open(target_path, 'r') as f:
                self.assertEqual(f.read(), 'delta')

            # Exclusive modes behave like built-in open: succeed once when the
            # target does not exist and fail subsequently.
            os.unlink(target_path)
            with atomic_write_lock(target_path, mode='x') as f:
                f.write('epsilon')
            with open(target_path, 'r') as f:
                self.assertEqual(f.read(), 'epsilon')
            with self.assertRaises(FileExistsError):
                with atomic_write_lock(target_path, mode='x'):
                    pass

            os.unlink(target_path)
            with atomic_write_lock(target_path, mode='x+') as f:
                f.write('zeta')
                f.seek(0)
                self.assertEqual(f.read(), 'zeta')
            with open(target_path, 'r') as f:
                self.assertEqual(f.read(), 'zeta')
            with self.assertRaises(FileExistsError):
                with atomic_write_lock(target_path, mode='x+'):
                    pass

            # Calling through the symlink should fail for exclusive modes,
            # because the symlink path itself already exists.
            for exclusive_mode in ('x', 'x+'):
                with self.assertRaises(FileExistsError):
                    with atomic_write_lock(symlink_path, mode=exclusive_mode):
                        pass
        finally:
            os.chmod(ro_dir, 0o755)


class TestModeBehavior(unittest.TestCase):
    """Test the open_modes_behaviour helper."""

    def test_valid_modes(self):
        """Ensure valid modes expose the expected behavior flags."""
        cases = [
            ('r', dict(read=True, write=False, append=False,
                       truncate=False, create=False, must_exist=True,
                       binary=False, exclusive=False)),
            ('w+', dict(read=True, write=True, append=False,
                        truncate=True, create=True, must_exist=False,
                        binary=False, exclusive=False)),
            ('rb', dict(read=True, write=False, append=False,
                        truncate=False, create=False, must_exist=True,
                        binary=True, exclusive=False)),
            ('a+', dict(read=True, write=True, append=True,
                        truncate=False, create=True, must_exist=False,
                        binary=False, exclusive=False)),
            ('x', dict(read=False, write=True, append=False,
                       truncate=False, create=True, must_exist=False,
                       binary=False, exclusive=True)),
            ('x+', dict(read=True, write=True, append=False,
                        truncate=False, create=True, must_exist=False,
                        binary=False, exclusive=True)),
            ('a', dict(read=False, write=True, append=True,
                       truncate=False, create=True, must_exist=False,
                       binary=False, exclusive=False)),
            ('r+', dict(read=True, write=True, append=False,
                        truncate=False, create=False, must_exist=True,
                        binary=False, exclusive=False)),
        ]

        for mode, expected in cases:
            with self.subTest(mode=mode):
                behavior = open_modes_behaviour(mode)
                for attr, value in expected.items():
                    self.assertEqual(getattr(behavior, attr), value,
                                     f"{mode} expected {attr}={value}")
                self.assertEqual(behavior.text, not behavior.binary)

    def test_invalid_modes_raise(self):
        """Invalid combinations should raise ValueError."""
        for mode in ('rtb', 'invalid'):
            with self.subTest(mode=mode):
                with self.assertRaises(ValueError):
                    open_modes_behaviour(mode)


@unittest.skipIf(sys.platform.startswith('win'), "Symlink test requires Unix-like system")
class TestSymlinkChain(unittest.TestCase):
    """Writing through a chain of symlinks (link1 -> link2 -> real) writes
    `real`, and keeps both links (only one level was resolved: `link2` was
    replaced by a regular file, and `real` was not changed)."""

    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.real = os.path.join(self.test_dir, 'sub', 'real')
        os.mkdir(os.path.dirname(self.real))
        with open(self.real, 'w') as f:
            f.write('old')
        self.link2 = os.path.join(self.test_dir, 'link2')
        os.symlink(os.path.join('sub', 'real'), self.link2)
        self.link1 = os.path.join(self.test_dir, 'link1')
        os.symlink('link2', self.link1)

    def tearDown(self):
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def _check(self):
        self.assertTrue(os.path.islink(self.link1))
        self.assertTrue(os.path.islink(self.link2), 'the inner symlink was replaced')
        with open(self.real) as f:
            self.assertEqual(f.read(), 'new')
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.real))), ['real'])

    def test_atomic_write_lock(self):
        with atomic_write_lock(self.link1) as f:
            f.write('new')
        self._check()

    def test_atomic_write_no_lock(self):
        with atomic_write_no_lock(self.link1) as f:
            f.write('new')
        self._check()

    def test_atomic_write_content_with_lock(self):
        atomic_write_content_with_lock(self.link1, 'new')
        self._check()


@unittest.skipUnless(HAVE_FCNTL and hasattr(os, 'fork'), 'needs fcntl and fork')
class TestLockAcrossFork(unittest.TestCase):
    """A `flock` lock belongs to the open file description, that a forked
    child shares: the lock must stay with the process that took it."""

    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.target = os.path.join(self.test_dir, 'target')
        self.children = []

    def tearDown(self):
        import signal
        for pid in self.children:
            try:
                os.kill(pid, signal.SIGKILL)
                os.waitpid(pid, 0)
            except (ProcessLookupError, ChildProcessError):
                pass
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def test_holder_dies_child_alive(self):
        """The holder dies (e.g. `kill -9` of the coldoc_tasks server) while
        a child forked meanwhile is alive: the lock is free."""
        r, w = os.pipe()
        holder = os.fork()
        if holder == 0:
            # the holder: take the lock, fork a long lived child, die
            try:
                os.close(r)
                lock = FcntlFileLock(self.target)
                lock.__enter__()
                child = os.fork()
                if child == 0:
                    time.sleep(10)
                    os._exit(0)
                os.write(w, str(child).encode())
            finally:
                os._exit(0)
        os.close(w)
        child = int(os.read(r, 100))
        os.close(r)
        self.children.append(child)
        os.waitpid(holder, 0)
        got_it = False
        try:
            with FcntlFileLock(self.target, timeout=1):
                got_it = True
        except LockTimeout:
            pass
        self.assertTrue(got_it, 'the lock of a dead process is held by its forked child')

    def test_child_leaves_the_with(self):
        """A forked child that leaves the `with` block (runs `__exit__`)
        does not release the lock of its parent, nor remove the `.lock` file."""
        lock = FcntlFileLock(self.target)
        with lock:
            child = os.fork()
            if child == 0:
                try:
                    lock.__exit__(None, None, None)
                finally:
                    os._exit(0)
            self.children.append(child)
            os.waitpid(child, 0)
            self.children.remove(child)
            self.assertTrue(os.path.exists(self.target + '.lock'), 'the child removed the `.lock` file')
            other_got_it = False
            try:
                with FcntlFileLock(self.target, timeout=0.3):
                    other_got_it = True
            except LockTimeout:
                pass
            self.assertFalse(other_got_it, 'the child released the lock of its parent')


@unittest.skipIf(sys.platform.startswith('win'), "File permissions test requires Unix-like system")
class TestNewFileMode(unittest.TestCase):
    """A new file gets the mode that `open()` would give (0666 & ~umask),
    not the 0600 of the temporary file (W3)."""

    def setUp(self):
        self.test_dir = tempfile.mkdtemp()
        self.old_umask = os.umask(0o022)

    def tearDown(self):
        os.umask(self.old_umask)
        shutil.rmtree(self.test_dir, ignore_errors=True)

    def _expected(self, umask):
        os.umask(umask)
        p = os.path.join(self.test_dir, 'by_open_%o' % umask)
        with open(p, 'w') as f:
            f.write('x')
        return os.stat(p).st_mode & 0o777

    def _check(self, write):
        import stat
        for umask in (0o022, 0o077, 0o002):
            with self.subTest(umask='%o' % umask):
                expected = self._expected(umask)
                p = os.path.join(self.test_dir, 'new_%o' % umask)
                write(p)
                self.assertEqual(oct(os.stat(p).st_mode & 0o777), oct(expected))
                # an existing file keeps its mode
                os.chmod(p, 0o640)
                write(p)
                self.assertEqual(oct(os.stat(p).st_mode & 0o777), oct(0o640))

    def test_proc_read_only_on_linux(self):
        """the umask is read from /proc only on Linux; elsewhere with os.umask()"""
        import builtins
        from unittest import mock
        import wrap_lockfile
        real_open = builtins.open
        def no_proc_open(path, *a, **k):
            if str(path).startswith('/proc/'):
                raise AssertionError('opened %r' % (path,))
            return real_open(path, *a, **k)
        os.umask(0o027)
        for platform in ('darwin', 'win32', 'freebsd14'):
            with self.subTest(platform=platform), \
                 mock.patch.object(wrap_lockfile.sys, 'platform', platform), \
                 mock.patch('builtins.open', no_proc_open):
                self.assertEqual(oct(wrap_lockfile._current_umask()), oct(0o027))
        if os.path.exists('/proc/self/status'):
            with mock.patch.object(wrap_lockfile.os, 'umask', side_effect=AssertionError('os.umask called')):
                self.assertEqual(oct(wrap_lockfile._current_umask()), oct(0o027))

    def test_atomic_write_lock(self):
        def write(p):
            with atomic_write_lock(p) as f:
                f.write('new')
        self._check(write)

    def test_atomic_write_no_lock(self):
        def write(p):
            with atomic_write_no_lock(p) as f:
                f.write('new')
        self._check(write)

    def test_atomic_write_content_with_lock(self):
        self._check(lambda p: atomic_write_content_with_lock(p, 'new'))


if __name__ == '__main__':
    unittest.main()
