"""
File locking utilities with fallback implementations.

Provides a unified interface for file locking that:
1. On Unix uses an fcntl.flock-based implementation (released by the
   kernel if the process dies)
2. Otherwise uses the 'lockfile' library if available
3. On Windows falls back to msvcrt.locking
4. Falls back to no-op context manager if none is available
"""

import os
import sys
import errno
import tempfile
import shutil
import time
import contextlib
import subprocess
import re
from threading import local

import logging
logger = logging.getLogger(__name__)

CP_HAS_REFLINK = None

try:
    if sys.platform.startswith('linux'):
        # Check for GNU coreutils --reflink support
        p = subprocess.run(["cp", "--help"], capture_output=True, text=True)
        output = p.stdout + p.stderr
        if '--reflink' in output:
            CP_HAS_REFLINK = '--reflink=auto'
    elif sys.platform.startswith('darwin'):
        # macOS uses -c for APFS clonefile (macOS 10.13+)
        p = subprocess.run(["cp", "--help"], capture_output=True, text=True)
        output = p.stdout + p.stderr
        if '-c' in output or 'clonefile' in output:
            CP_HAS_REFLINK = '-c'
    # FreeBSD, OpenBSD, NetBSD, and other BSDs don't have direct cp equivalents
    # so CP_HAS_REFLINK remains None
    # Similarly for MS Windows
except Exception as e:
    sys.stderr.write('(wrap_lockfile failed when detecting copy-on-write support)\n')


####################### fallback exceptions and implementations

class LockTimeout(Exception):
    """Exception raised when lock acquisition times out."""
    pass


class AlreadyLocked(Exception):
    """Exception raised when file is already locked."""
    pass


class LockFailed(Exception):
    """Exception raised when lock acquisition fails."""
    pass


# Default: no-op implementations
def mylockfile(fil, timeout=None):
    """Fake lockfile context - does nothing."""
    return contextlib.nullcontext()

myLockTimeout = LockTimeout
mylockfile_exceptions = ()

############################# use lockfile

# Try to import the lockfile library
try:
    import lockfile
    # Use the real lockfile library
    mylockfile = lockfile.FileLock
    myLockTimeout = lockfile.LockTimeout
    mylockfile_exceptions = (
        lockfile.LockTimeout,
        lockfile.AlreadyLocked,
        lockfile.LockFailed
    )
except ImportError:
    lockfile = None

########################## use fcntl

# will use fcntl for fallback implementation (Unix/Linux only)
try:
    import fcntl
    HAVE_FCNTL = True
except ImportError:
    fcntl = None
    HAVE_FCNTL = False


# Fallback: implement our own using fcntl.flock if available
if HAVE_FCNTL:
    import time

    # the files of the locks held by this process: a `flock` lock belongs to
    # the open file description, that a forked child shares; the child closes
    # its copy, so that the lock stays with the process that took it (else a
    # long lived child, e.g. a job of a server, keeps the lock of the server
    # after the server died)
    _held_lock_files = set()

    def _close_inherited_locks():
        for f in list(_held_lock_files):
            try:
                # closing a copy does not release the lock of the parent
                f.close()
            except Exception:
                pass
        _held_lock_files.clear()

    if hasattr(os, 'register_at_fork'):
        os.register_at_fork(after_in_child=_close_inherited_locks)

    class FcntlFileLock(local):
        """
        File locking implementation using fcntl.flock.

        This is a context manager that provides exclusive file locking
        on Unix-like systems using the flock system call.
        """

        def __init__(self, filename, timeout=None):
            """
            Initialize the file lock.

            Args:
                filename (str): Path to file to lock (can be the file itself
                               or a separate .lock file)
                timeout (float): Maximum time to wait for lock in seconds
                               (None = wait indefinitely)
            """
            self.filename = filename
            self.lockfile = filename + '.lock'
            self.timeout = timeout
            self.fd = None
            self.pid = None

        def _flock(self, start_time):
            """Lock `self.fd`, waiting at most until `self.timeout` from `start_time`."""
            if self.timeout is None:
                # Wait indefinitely for lock
                try:
                    fcntl.flock(self.fd.fileno(), fcntl.LOCK_EX)
                except IOError as e:
                    self.fd.close()
                    self.fd = None
                    if e.errno == errno.EWOULDBLOCK:
                        raise AlreadyLocked("File is already locked: %s" % self.filename)
                    else:
                        raise LockFailed("Failed to acquire lock: %s" % e)
                return
            # Try to acquire lock with timeout
            while True:
                try:
                    # Try non-blocking lock
                    fcntl.flock(self.fd.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    return  # Lock acquired
                except IOError as e:
                    if e.errno in (errno.EWOULDBLOCK, errno.EACCES):
                        # Lock is held by someone else
                        self._check_timeout(start_time)
                        # Wait a bit and retry
                        time.sleep(0.01)
                    else:
                        self.fd.close()
                        self.fd = None
                        raise LockFailed("Failed to acquire lock: %s" % e)

        def _check_timeout(self, start_time):
            elapsed = time.time() - start_time
            if self.timeout is not None and elapsed >= self.timeout:
                if self.fd:
                    self.fd.close()
                    self.fd = None
                raise LockTimeout(
                    "Timeout waiting for lock on %s after %.1f seconds"
                    % (self.filename, elapsed)
                )

        def __enter__(self):
            """Acquire the lock."""
            start_time = time.time()
            while True:
                # Create/open lock file
                self.fd = open(self.lockfile, 'w')
                self._flock(start_time)
                # The holder removes the `.lock` file when it releases the lock
                # (see `__exit__`): if we locked a file that was removed (or
                # replaced) meanwhile, we do not hold the lock of the current
                # `.lock` file, that another process may lock: retry.
                fst = os.fstat(self.fd.fileno())
                try:
                    st = os.stat(self.lockfile)
                    same = (st.st_dev, st.st_ino) == (fst.st_dev, fst.st_ino)
                except FileNotFoundError:
                    same = False
                if same:
                    self.pid = os.getpid()
                    _held_lock_files.add(self.fd)
                    return self
                self.fd.close()
                self.fd = None
                self._check_timeout(start_time)

        def __exit__(self, exc_type, exc_val, exc_tb):
            """Release the lock."""
            if self.fd and self.pid != os.getpid():
                # a forked child: the lock is of the parent, that keeps it
                # (the child copy of the file was closed at fork)
                self.fd = None
                return False
            if self.fd:
                _held_lock_files.discard(self.fd)
                try:
                    # Remove the lock file while still holding the lock:
                    # a waiter that then locks the removed file will notice
                    # it (see `__enter__`) and retry
                    os.unlink(self.lockfile)
                except Exception:
                    pass  # Ignore errors during cleanup
                try:
                    fcntl.flock(self.fd.fileno(), fcntl.LOCK_UN)
                except Exception:
                    pass  # Ignore errors during unlock
                finally:
                    self.fd.close()
                    self.fd = None

            return False  # Don't suppress exceptions

######################################## mscvrt

try:
    import msvcrt
except ImportError:
    msvcrt = None


if msvcrt and sys.platform.startswith('win'):
    # On Windows, use msvcrt.locking
    class msvcrtFileLock(local):
        """
        File locking implementation using msvcrt.locking.

        This is a context manager that provides exclusive file locking
        on Windows systems using the msvcrt locking mechanism.
        """

        def __init__(self, filename, timeout=None):
            """
            Initialize the file lock.

            Args:
                filename (str): Path to file to lock (can be the file itself
                               or a separate .lock file)
                timeout (float): Maximum time to wait for lock in seconds
                               (None = wait indefinitely)
            """
            self.filename = filename
            self.lockfile = filename + '.lock'
            self.timeout = timeout
            self.fd = None

        def __enter__(self):
            """Acquire the lock."""
            # Create/open lock file
            self.fd = open(self.lockfile, 'w')

            start_time = time.time()

            if self.timeout is None:
                # Wait indefinitely for lock
                try:
                    # Use blocking lock (LK_LOCK)
                    msvcrt.locking(self.fd.fileno(), msvcrt.LK_LOCK, 1)
                except IOError as e:
                    self.fd.close()
                    self.fd = None
                    if e.errno == errno.EACCES:
                        raise AlreadyLocked("File is already locked: %s" % self.filename)
                    else:
                        raise LockFailed("Failed to acquire lock: %s" % e)
            else:
                # Try to acquire lock with timeout
                while True:
                    try:
                        # Try non-blocking lock (LK_NBLCK)
                        msvcrt.locking(self.fd.fileno(), msvcrt.LK_NBLCK, 1)
                        break  # Lock acquired
                    except IOError as e:
                        if e.errno in (errno.EACCES, errno.EAGAIN):
                            # Lock is held by someone else
                            elapsed = time.time() - start_time
                            if elapsed >= self.timeout:
                                self.fd.close()
                                self.fd = None
                                raise LockTimeout(
                                    "Timeout waiting for lock on %s after %.1f seconds"
                                    % (self.filename, elapsed)
                                )
                            # Wait a bit and retry
                            time.sleep(0.01)
                        else:
                            self.fd.close()
                            self.fd = None
                            raise LockFailed("Failed to acquire lock: %s" % e)

            return self

        def __exit__(self, exc_type, exc_val, exc_tb):
            """Release the lock."""
            if self.fd:
                try:
                    # Unlock the file (LK_UNLCK)
                    msvcrt.locking(self.fd.fileno(), msvcrt.LK_UNLCK, 1)
                except Exception:
                    pass  # Ignore errors during unlock
                finally:
                    self.fd.close()
                    self.fd = None
                    # Clean up lock file
                    try:
                        os.unlink(self.lockfile)
                    except Exception:
                        pass  # Ignore errors during cleanup

            return False  # Don't suppress exceptions


######################################### chose implementation

# On Unix prefer `flock`, also when the `lockfile` library is installed:
# the kernel releases a `flock` lock when its process dies, while the
# `lockfile.FileLock` (`LinkLockFile`) of a dead process stays forever
# and every later attempt times out.
if HAVE_FCNTL:
    # Use Unix/Linux fcntl-based implementation
    mylockfile = FcntlFileLock
    myLockTimeout = LockTimeout
    mylockfile_exceptions = (LockTimeout, AlreadyLocked, LockFailed)
elif lockfile is not None:
    # keep the `lockfile` library, chosen above
    pass
elif msvcrt and sys.platform.startswith('win'):
    # Use Windows-specific msvcrt implementation
    mylockfile = msvcrtFileLock
    myLockTimeout = LockTimeout
    mylockfile_exceptions = (LockTimeout, AlreadyLocked, LockFailed)
else:
    # No locking available - keep no-op implementation
    # mylockfile, myLockTimeout, mylockfile_exceptions already set above
    pass

########################################## file mode for opening
class ModeBehavior:
    """Represents the behavior characteristics of a file opening mode."""
    
    def __init__(self, read=False, write=False, append=False, truncate=False, 
                 create=False, must_exist=False, binary=False, exclusive=False):
        self.read = read
        self.write = write
        self.append = append
        self.truncate = truncate
        self.create = create
        self.must_exist = must_exist
        self.binary = binary
        self.exclusive = exclusive
    
    @property
    def text(self):
        return not self.binary
    
    def __repr__(self):
        attrs = [f"{k}={v}" for k, v in self.__dict__.items() if v]
        return f"ModeBehavior({', '.join(attrs)})"


def open_modes_behaviour(mode):
    """
    Returns the behavior characteristics of Python file opening modes.
    
    Args:
        mode (str): File opening mode (e.g., 'r', 'w', 'w+', 'rb', etc.)
    
    Returns:
        ModeBehavior: Object with boolean attributes for mode behaviors
    
    Raises:
        ValueError: If mode is invalid
    """
    # Extract binary/text and base mode
    binary = 'b' in mode
    text_explicit = 't' in mode
    base_mode = mode.replace('b', '').replace('t', '')
    
    # Validate mode
    if binary and text_explicit:
        raise ValueError(f"Invalid file mode: '{mode}'. Cannot specify both 'b' and 't'")
    
    allowed_modes = ('r', 'r+', 'w', 'w+', 'a', 'a+', 'x', 'x+')
    if base_mode not in allowed_modes:
        raise ValueError(f"Invalid file mode: '{mode}'. Valid modes are: {', '.join(allowed_modes)} (with optional 'b' or 't')")
    
    
    # Initialize behavior object
    mb = ModeBehavior(binary=binary)
    
    # Set behaviors based on mode
    mb.read = '+' in base_mode or base_mode == 'r'
    mb.write = base_mode != 'r'
    mb.append = 'a' in base_mode
    mb.truncate = 'w' in base_mode
    mb.create = base_mode != 'r' and base_mode != 'r+'
    mb.must_exist = 'r' in base_mode
    mb.exclusive = 'x' in base_mode
    
    return mb


#################################### atomic calls

def _current_umask():
    """ the umask of this process; on Linux read from /proc, since `os.umask()`
    changes it (for a moment, but for all the threads); elsewhere with `os.umask()` """
    if sys.platform.startswith('linux'):
        try:
            with open('/proc/self/status') as f:
                for line in f:
                    if line.startswith('Umask:'):
                        return int(line.split()[1], 8)
        except (OSError, ValueError, IndexError):
            pass
    mask = os.umask(0o022)
    os.umask(mask)
    return mask

def _new_file_mode():
    """ the mode that `open()` gives to a new file; the temporary files are
    created 0600, the files written here must not """
    return 0o666 & ~_current_umask()

def _resolve_target(filename):
    """ the file that `filename` refers to, following all the symlinks
    (also a chain of them, and symlinks in the directories): writing it keeps
    the symlinks; the target need not exist (a dangling symlink) """
    return os.path.realpath(os.path.abspath(filename))

def atomic_write_content_with_lock(filepath, content, use_lock=True, timeout=None, temp_suffix='.tmp'):
    """
    Atomically write content to a file with optional locking.

    This function implements the write-to-temp-then-rename pattern for atomic file updates.
    Uses file locking to prevent concurrent writes from corrupting the file.

    Process:
    1. Acquire lock on target file (if use_lock=True)
    2. Write content to temporary file (unique temp file in same directory)
    3. Atomically rename temporary file to target file (preserves symlinks)
    4. Release lock

    If any step fails, the temporary file is cleaned up and the original file remains intact.

    Args:
        filepath (str): Path to the target file
        content (str or bytes): Content to write to the file
        use_lock (bool): Whether to use file locking (default: True)
        timeout (float): Lock timeout in seconds (None = wait indefinitely)
        temp_suffix (str): Suffix for temporary file (default: '.tmp')

    Raises:
        LockTimeout: If lock cannot be acquired within timeout
        IOError: If file operations fail
        OSError: If rename fails or permissions issues

    Returns:
        None
    """
    # Resolve symlinks to get the actual target file, but preserve the symlink itself
    filepath = os.path.abspath(filepath)

    # Check if the path exists and is not a regular file (or symlink to file)
    if os.path.exists(filepath) and not os.path.isfile(filepath):
        raise RuntimeError('Works only on files, not %r' % filepath)

    # the file at the end of the chain of symlinks (if any): the symlinks are kept
    target_name = _resolve_target(filepath)

    def _write_and_rename():
        """Inner function that performs the actual write and rename."""
        # Create a unique temporary file in the same directory as the target (not the symlink)
        dir_name = os.path.dirname(target_name) or '.'
        base_name = os.path.basename(filepath)

        # Use tempfile to create a unique temporary file
        mode = 'wb' if isinstance(content, bytes) else 'w'
        fd = None
        temp_file = None

        try:
            # Create temporary file with unique name in target directory
            fd = tempfile.mkstemp(dir=dir_name, prefix=base_name + '_', suffix=temp_suffix)
            temp_file = fd[1]  # Get the filename
            os.close(fd[0])  # Close the file descriptor

            # Write to temporary file
            with open(temp_file, mode) as f:
                f.write(content)

            # Preserve file permissions if the target file existed
            if os.path.exists(target_name):
                st_mode = None
                try:
                    original_stat = os.stat(target_name)
                    st_mode = original_stat.st_mode
                    os.chmod(temp_file, st_mode)
                except (OSError, IOError) as E:
                    # If permission copy fails, continue anyway
                    logger.error(f'Could not preserve permission {st_mode} for {target_name} : {E}')
            else:
                # a new file: the mode that `open()` would give
                os.chmod(temp_file, _new_file_mode())

            # Atomic replace keeps the write single-step across platforms
            os.replace(temp_file, target_name)

        except Exception:
            # Clean up temporary file on failure
            if temp_file and os.path.exists(temp_file):
                try:
                    os.unlink(temp_file)
                except Exception:
                    pass  # Ignore cleanup errors
            raise

    # Execute with or without locking
    if use_lock:
        lock = mylockfile(target_name, timeout=timeout)
        with lock:
            _write_and_rename()
    else:
        _write_and_rename()

class atomic_write_no_lock(object):
    """Context manager for atomically writing to a file without locking.

    Usage:
        with atomic_write_no_lock('filename.txt') as f:
            f.write('Hello, world!')

    This ensures the file is only updated if all write operations succeed.
    Does NOT use file locking - use atomic_write_lock for concurrent access.
    """

    def __init__(self, filename, mode='w', buffering=-1, encoding=None,
                 errors=None, newline=None, closefd=True, **V):
        """Initialize the atomic file writer.

        Args:
            filename: The target file to write to atomically
            mode, buffering, encoding, errors, newline, closefd:
                Same parameters as built-in open() function
        """
        self.filename = os.path.abspath(filename)
        self.mode = mode
        self.mode_behaviour = open_modes_behaviour(mode)
        self.buffering = buffering
        self.encoding = encoding
        self.errors = errors
        self.newline = newline
        self.closefd = closefd
        self._temp_file = None
        self._temp_filename = None
        self.V = V
        self.st_mode = None

    def __enter__(self):
        """Create and open a temporary file for writing."""
        # Check for read-only mode - atomic write doesn't make sense for read-only
        if not self.mode_behaviour.write:
            raise ValueError('atomic_write_no_lock does not support read-only mode: %r' % self.mode)

        # Check if the path exists and is not a regular file (or symlink to file)
        if os.path.exists(self.filename):
            # note that exclusive opening will not tranverse thru symlinks!
            if self.mode_behaviour.exclusive:
                raise FileExistsError(
                    errno.EEXIST,
                    os.strerror(errno.EEXIST),
                    self.filename,
                )
            if not os.path.isfile(self.filename):
                raise RuntimeError('Works only on files, not %r' % self.filename)
        elif self.mode_behaviour.must_exist:
            # this triggers also on dangling symlinks
            raise FileNotFoundError(
                errno.ENOENT,
                os.strerror(errno.ENOENT),
                self.filename,
            )

        # Handle symlinks - resolve the target but preserve the symlinks
        self.target_name = _resolve_target(self.filename)


        if os.path.exists(self.target_name):
            try:
                original_stat = os.stat(self.target_name)
                self.st_mode = original_stat.st_mode
            except (OSError, IOError) as E:
                # If permission copy fails, continue anyway
                logger.error(f'Could not read permission for {self.target_name} : {E}')

        self.target_dir = os.path.dirname(self.target_name)
        # Ensure the target directory exists
        #if target_dir and not os.path.exists(target_dir):
        #    os.makedirs(target_dir)

        # Create a temporary file in the same directory as the target file
        D = self.target_dir

        # Build kwargs - don't pass encoding parameters in binary mode
        kwargs = {
            'mode': self.mode,
            'buffering': self.buffering,
            'delete': False,
            'dir': D if D else '.',
            'prefix': os.path.basename(self.filename) + '_',
            'suffix': '.tmp'
        }

        # Only add text-mode parameters if not in binary mode
        if self.mode_behaviour.text:
            kwargs['encoding'] = self.encoding
            kwargs['errors'] = self.errors
            kwargs['newline'] = self.newline

        # Merge in any additional kwargs from **V
        kwargs.update(self.V)

        self._temp_file = tempfile.NamedTemporaryFile(**kwargs)
        self._temp_filename = self._temp_file.name

        # For append mode or update modes, copy existing content to temp file
        # This applies to: 'a', 'a+', 'r+', 'w+', 'ab', 'a+b', 'r+b', 'w+b'
        if os.path.exists(self.target_name) and not self.mode_behaviour.truncate:
            # Copy the existing file content to the temporary file using COW when available
            try:
                self._temp_file.close()
                reflinked = False
                if CP_HAS_REFLINK:
                    # Use cp with --reflink=auto to exploit COW filesystems (btrfs, xfs, etc.)
                    proc = subprocess.run(["cp", "-p", CP_HAS_REFLINK, str(self.target_name), str(self._temp_filename)],
                                          capture_output=True)
                    reflinked = 0 == (proc.returncode)
                    if not reflinked:
                        logger.warning(f'`cp -p {CP_HAS_REFLINK} {self.target_name!s} {self._temp_filename!s}` failed,'
                                       f' stdout={proc.stdout} ,stderr={proc.stderr}')
                if not reflinked:
                    shutil.copy2(self.target_name, self._temp_filename, follow_symlinks=True)

                # Reopen the temp file in the requested mode
                self._temp_file = open(self._temp_filename, self.mode,
                                      buffering=self.buffering,
                                      encoding=self.encoding if self.mode_behaviour.text else None,
                                      errors=self.errors if self.mode_behaviour.text  else None,
                                      newline=self.newline if self.mode_behaviour.text else None)
            except Exception:
                # Clean up temp file on failure
                if os.path.exists(self._temp_filename):
                    try:
                        os.remove(self._temp_filename)
                    except Exception:
                        pass
                raise

        return self._temp_file

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Close the temporary file and move it to the target filename if no exceptions occurred."""
        # Always close the file
        if self._temp_file:
            self._temp_file.close()

        # If there was no exception, atomically move the temp file to the target file
        if exc_type is None:
            # Preserve file permissions if the target file existed
            if os.path.exists(self.target_name):
                st_mode = None
                try:
                    original_stat = os.stat(self.target_name)
                    st_mode = original_stat.st_mode
                    if st_mode != self.st_mode:
                        logger.warning('File %r mode changed during writing, from %s to %s ',
                                       self.target_name, self.st_mode, st_mode)
                    os.chmod(self._temp_filename, st_mode)
                except (OSError, IOError) as E:
                    # If permission copy fails, continue anyway
                    logger.error(f'Could not preserve permission {st_mode} for {self.target_name} : {E}')
            else:
                # a new file: the mode that `open()` would give
                os.chmod(self._temp_filename, _new_file_mode())

            # Move the temp file to the destination (preserves symlink if filename was a symlink)
            os.replace(self._temp_filename, self.target_name)
        else:
            # If there was an exception, remove the temp file
            if os.path.exists(self._temp_filename):
                os.remove(self._temp_filename)

        # Don't suppress exceptions
        return False


class atomic_write_lock(atomic_write_no_lock):
    """Context manager for atomically writing to a file WITH file locking.

    Usage:
        with atomic_write_lock('filename.txt') as f:
            f.write('Hello, world!')

    This ensures the file is only updated if all write operations succeed,
    and uses mylockfile for concurrent access protection.
    """

    def __init__(self, filename, mode='w', buffering=-1, encoding=None,
                 errors=None, newline=None, closefd=True, lock_timeout=None, **V):
        """Initialize the atomic file writer with locking.

        Args:
            filename: The target file to write to atomically
            mode, buffering, encoding, errors, newline, closefd:
                Same parameters as built-in open() function
            lock_timeout: Timeout for lock acquisition (None = wait indefinitely)
        """
        # Call parent constructor
        super().__init__(filename, mode=mode, buffering=buffering, encoding=encoding,
                        errors=errors, newline=newline, closefd=closefd, **V)

        self.lock_timeout = lock_timeout
        self._lock = None

    def __enter__(self):
        """Acquire lock and create temporary file for writing."""
        # First, acquire the lock using mylockfile. Lock the resolved target so
        # aliases and read-only symlink parents behave consistently.
        lock_target = _resolve_target(self.filename)
        self._lock = mylockfile(lock_target, timeout=self.lock_timeout)
        self._lock.__enter__()

        try:
            # Call parent's __enter__ to create the temporary file
            return super().__enter__()
        except Exception:
            # If temp file creation fails, release the lock
            if self._lock:
                try:
                    self._lock.__exit__(None, None, None)
                except Exception:
                    pass  # Ignore errors during cleanup
            raise

    def __exit__(self, exc_type, exc_val, exc_tb):
        """Close temp file, move to target if successful, and release lock."""
        try:
            # Call parent's __exit__ to handle file operations
            super().__exit__(exc_type, exc_val, exc_tb)
        finally:
            # Always release the lock by calling mylockfile's __exit__
            if self._lock:
                try:
                    self._lock.__exit__(exc_type, exc_val, exc_tb)
                except Exception:
                    pass  # Ignore errors during lock release

        # Don't suppress exceptions
        return False


# Convenient alias: atomic_write uses locking by default
atomic_write = atomic_write_lock

