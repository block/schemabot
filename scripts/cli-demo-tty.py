#!/usr/bin/env python3
"""Give a local CLI demo a terminal without opening the user's terminal."""
import fcntl
import os
import pty
import struct
import subprocess
import sys
import termios
import threading

# The terminal size the child sees, so the watcher lays its view out as it
# would in a typical window rather than in a zero-sized one.
ROWS, COLUMNS = 40, 120


def read_all(master, chunks):
    """Read the child's terminal output until every writer has closed it."""
    while True:
        try:
            data = os.read(master, 65536)
        except OSError:
            # Reading the master of a closed terminal fails with EIO.
            return
        if not data:
            return
        chunks.append(data)


def main():
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", ROWS, COLUMNS, 0, 0))
    # Typed input must not echo into the captured output, and the output keeps
    # the plain newlines the command writes.
    attrs = termios.tcgetattr(slave)
    attrs[1] &= ~termios.ONLCR
    attrs[3] &= ~termios.ECHO
    termios.tcsetattr(slave, termios.TCSANOW, attrs)
    chunks = []
    reader = threading.Thread(target=read_all, args=(master, chunks), daemon=True)
    try:
        # Confirmation is buffered until the command reads it. The watcher
        # uses the same terminal afterward, for both input and output. A
        # command that asks for no confirmation is given no input, since the
        # watcher would read it as key presses.
        answer = os.environ.get("CLI_DEMO_INPUT", "yes\n")
        if answer:
            os.write(master, answer.encode())
        child = subprocess.Popen(
            sys.argv[1:], stdin=slave, stdout=slave, stderr=subprocess.PIPE,
        )
        os.close(slave)
        slave = -1
        reader.start()
        try:
            _, stderr = child.communicate(timeout=20)
        except subprocess.TimeoutExpired:
            child.kill()
            _, stderr = child.communicate()
        reader.join(timeout=5)
        sys.stdout.buffer.write(b"".join(chunks).replace(b"\r", b""))
        sys.stderr.buffer.write(stderr)
        return child.returncode
    finally:
        if slave != -1:
            os.close(slave)
        os.close(master)


if __name__ == "__main__":
    sys.exit(main())
