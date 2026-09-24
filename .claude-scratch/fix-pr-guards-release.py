# Narrows pr-guards.py's release ask:
# 1. Read-only `git tag` listings (--list, -l, --contains, --points-at, --sort, -n) no longer ask.
# 2. Text inside a heredoc or quoted script body is still scanned, so a marker gate is added:
#    once Armand authorizes a version with `mkdir -p ~/.claude/pr-fastlane/release-ok && touch ~/.claude/pr-fastlane/release-ok/vX.Y.Z`,
#    a command whose only versions are authorized ones runs without asking.
import pathlib
import re

f = pathlib.Path.home() / ".claude/pr-fastlane/hooks/pr-guards.py"
s = f.read_text()

old_re = '''RELEASE = re.compile(r"\\brelease\\s+create\\b"
                     r"|\\bgit" + ARGS + r"(tag|push)\\b[^|;&]*(\\bv\\d+\\.\\d+|--tags\\b|refs/tags/)")'''
new_re = '''RELEASE = re.compile(r"\\brelease\\s+create\\b"
                     r"|\\bgit" + ARGS + r"(tag(?!\\s+(?:-l|--list|--contains|--points-at|--sort|-n)\\b)|push)\\b"
                     r"[^|;&]*(\\bv\\d+\\.\\d+|--tags\\b|refs/tags/)")
RELEASE_VERSION = re.compile(r"\\bv\\d+\\.\\d+\\.\\d+\\b")
# Armand authorizes one release by creating this file himself: touch ~/.claude/pr-fastlane/release-ok/vX.Y.Z
RELEASE_OK_DIR = os.path.expanduser("~/.claude/pr-fastlane/release-ok")'''

old_fn = '''def guard_release(command):
    if RELEASE.search(normalize(command)):'''
new_fn = '''def guard_release(command):
    text = normalize(command)
    if RELEASE.search(text):
        versions = set(RELEASE_VERSION.findall(text))
        if versions and all(os.path.exists(os.path.join(RELEASE_OK_DIR, v)) for v in versions):
            return'''

assert s.count(old_re) == 1, "RELEASE regex not found exactly once; pr-guards.py changed"
assert s.count(old_fn) == 1, "guard_release not found exactly once; pr-guards.py changed"
assert re.search(r"^import os\b|^import .*\bos\b", s, re.M), "pr-guards.py does not import os"
f.write_text(s.replace(old_re, new_re).replace(old_fn, new_fn))
print("patched", f)
