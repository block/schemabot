# Narrows pr-guards.py's release ask, in both the installed hook and the notes-repo source.
# 1. A version inside a branch name (git push -u origin armand/schemabot-dev-v0.1.92) is not a tag:
#    the version must stand alone as a refspec (preceded by space, ':' or '+') to count.
# 2. Read-only `git tag` listings (-l, --list, --contains, --points-at, --sort, -n) do not ask.
# 3. Marker gate: once Armand authorizes a version with
#    `mkdir -p ~/.claude/pr-fastlane/release-ok && touch ~/.claude/pr-fastlane/release-ok/vX.Y.Z`,
#    a command whose only versions are authorized ones runs without asking.
# `gh release create` and pushes of --tags or refs/tags/ for unauthorized versions still ask.
import pathlib
import re

FILES = [
    pathlib.Path.home() / ".claude/pr-fastlane/hooks/pr-guards.py",
    pathlib.Path.home() / "Development/schema-change-notes/skills/schemabot-operator/hooks/pr-guards.py",
]

old_re = '''RELEASE = re.compile(r"\\brelease\\s+create\\b"
                     r"|\\bgit" + ARGS + r"(tag|push)\\b[^|;&]*(\\bv\\d+\\.\\d+|--tags\\b|refs/tags/)")'''
new_re = '''RELEASE = re.compile(r"\\brelease\\s+create\\b"
                     r"|\\bgit" + ARGS + r"(tag(?!\\s+(?:-l|--list|--contains|--points-at|--sort|-n)\\b)|push)\\b"
                     r"[^|;&]*((?:^|(?<=[\\s:+]))v\\d+\\.\\d+|--tags\\b|refs/tags/)")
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

for f in FILES:
    s = f.read_text()
    assert s.count(old_re) == 1, f"{f}: RELEASE regex not found exactly once"
    assert s.count(old_fn) == 1, f"{f}: guard_release not found exactly once"
    assert re.search(r"^import os\b|^import .*\bos\b", s, re.M), f"{f}: does not import os"
    f.write_text(s.replace(old_re, new_re).replace(old_fn, new_fn))
    print("patched", f)

# Self-check against the patched installed copy's regex.
ns = {}
src = FILES[0].read_text()
ARGS = re.search(r'^ARGS = (.+)$', src, re.M)
exec("import re, os\nARGS = " + ARGS.group(1) + "\n" + new_re, ns)
R = ns["RELEASE"]
asks = ["git push origin v0.1.93", "git push origin refs/tags/v0.1.93", "git push --tags",
        "git tag v0.1.93", "gh release create v0.1.93"]
quiet = ["git push -u origin armand/schemabot-dev-v0.1.92", "git tag --list 'v0.1.*'",
         "git push origin armand/bump-v0.1.92"]
for c in asks:
    assert R.search(c), f"should ask: {c}"
for c in quiet:
    assert not R.search(c), f"should not ask: {c}"
print("self-check ok")
