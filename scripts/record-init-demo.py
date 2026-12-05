#!/usr/bin/env python3
"""Record the real wizard and first plan using disposable databases.

Requires pyte (pip install pyte). Applies only to disposable --sample databases.
With --sample, Docker provisions a MySQL or PostgreSQL sample with customers and
orders; recording edits customers.email. No connection environment variables are needed.
Without --sample, set DATABASE_URL and SCHEMABOT_STORAGE_DSN to demo databases.
The target must contain users(id, email varchar(255)): public.users for Postgres,
shop.users for MySQL. Postgres also needs an empty analytics namespace.
"""
import argparse
import codecs
import difflib
import errno
import fcntl
import struct
import termios
import pyte
import json
import os
import re
from pathlib import Path
import pty
import select
import subprocess
import tempfile
import time

# The renderer draws the terminal in assets/src/terminal-theme.js, so the
# recorder answers the CLI's background color query with that terminal's
# background, and the CLI picks the palette it would pick there.
def background_reply():
    theme = (Path(__file__).resolve().parent.parent / 'assets/src/terminal-theme.js').read_text()
    match = re.search(r"\n  background: '#([0-9a-fA-F]{6})'", theme)
    if not match:
        raise SystemExit('assets/src/terminal-theme.js has no background color')
    r, g, b = (match.group(1)[i:i + 2] for i in (0, 2, 4))
    return f'\x1b]11;rgb:{r}{r}/{g}{g}/{b}{b}\x1b\\'.encode()

BACKGROUND_REPLY = background_reply()

# pyte does not know the kitty keyboard protocol that Bubble Tea turns on and
# off, and would print what follows the escape as text, so the recorder drops
# those sequences before the screen sees them.
KITTY_KEYBOARD = re.compile(r'\x1b\[[<>=?][0-9;]*u')

# The tail of a read that could be the start of one of those sequences.
KITTY_KEYBOARD_START = re.compile(r'\x1b(\[([<>=?][0-9;]*)?)?$')

class KeyboardEscapeFilter:
    """Drops kitty keyboard escapes from the CLI's output. A read can end
    part-way through an escape, so the filter holds back a tail that could
    be one until the next read completes it."""

    def __init__(self):
        self.pending = ''

    def feed(self, chunk):
        text = self.pending + chunk
        start = KITTY_KEYBOARD_START.search(text)
        self.pending = text[start.start():] if start else ''
        if start:
            text = text[:start.start()]
        return KITTY_KEYBOARD.sub('', text)

def record_apply(command, work, env):
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 88, 0, 0))
    screen = pyte.Screen(88, 24)
    stream = pyte.Stream(screen)
    decoder = codecs.getincrementaldecoder('utf-8')('replace')
    keyboard_escapes = KeyboardEscapeFilter()
    process = subprocess.Popen(command, cwd=work, env=env, stdin=slave, stdout=slave, stderr=slave)
    os.close(slave)
    frames, pending = [], []
    confirmed = False
    started = time.monotonic()
    try:
        while time.monotonic() - started < 90:
            if pending and time.monotonic() >= pending[0][0]:
                _, key = pending.pop(0)
                os.write(master, key.encode())
            readable, _, _ = select.select([master], [], [], .03)
            if readable:
                try:
                    data = os.read(master, 65536)
                except OSError as exc:
                    if exc.errno == errno.EIO: break
                    raise
                if not data: break
                chunk = decoder.decode(data)
                if '\x1b]11;' in chunk:
                    os.write(master, BACKGROUND_REPLY)
                stream.feed(keyboard_escapes.feed(chunk))
                rows = []
                for row in range(screen.lines):
                    spans = []
                    for col in range(screen.columns):
                        cell = screen.buffer[row][col]
                        style = [cell.fg, cell.bold] + ([cell.bg] if cell.bg != 'default' else [])
                        if spans and spans[-1]['style'] == style: spans[-1]['text'] += cell.data
                        else: spans.append({'style': style, 'text': cell.data})
                    while spans and not spans[-1]['text'].rstrip(): spans.pop()
                    if spans: spans[-1]['text'] = spans[-1]['text'].rstrip()
                    rows.append(spans or [{'style': ['default', False], 'text': ' '}])
                frames.append({'time': round(time.monotonic()-started, 3), 'rows': rows})
                if not confirmed and "Only 'yes'" in '\n'.join(screen.display):
                    now = time.monotonic()
                    pending = [(now+1.2+i*.15, c) for i,c in enumerate('yes\r')]
                    confirmed = True
            if process.poll() is not None and not readable: break
        process.wait(timeout=5)
        if process.returncode: raise RuntimeError('Apply failed: '+ '\n'.join(screen.display))
        if not confirmed: raise RuntimeError('Apply did not request confirmation')
        return frames, '\n'.join(screen.display)
    finally:
        os.close(master)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)

parser = argparse.ArgumentParser()
parser.add_argument('--sample', action='store_true')
parser.add_argument('--binary', required=True)
parser.add_argument('--output', required=True)
parser.add_argument('--paste-connection', action='store_true')
parser.add_argument('--integrated', action='store_true')
parser.add_argument('--engine', choices=['mysql', 'postgres'], default='postgres')
args = parser.parse_args()
binary = str(Path(args.binary).resolve())
work = Path(tempfile.mkdtemp(prefix='shop-demo-', dir='/tmp'))
(work / 'home').mkdir()
(work / 'schemabot').symlink_to(binary)
env = dict(os.environ, HOME=str(work / 'home'), SCHEMABOT_PROFILE='', SCHEMABOT_ENDPOINT='', SCHEMABOT_TOKEN='', TERM='xterm-256color', COLORTERM='truecolor', CLICOLOR_FORCE='1', NO_COLOR='', COLORFGBG='15;0')
pasted_connection = env.get('DATABASE_URL', '')
if args.paste_connection:
    env.pop('DATABASE_URL', None)
master, slave = pty.openpty()
fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 24, 88, 0, 0))
screen = pyte.Screen(88, 24)
stream = pyte.Stream(screen)
command = ['./schemabot', 'init']
process = subprocess.Popen(command, cwd=work, env=env, stdin=slave, stdout=slave, stderr=slave)
os.close(slave)
# Send individual keystrokes while continuing to read the terminal, so the
# recording captures typing, cursor movement, and checkbox changes as they happen.
engine_keys = [(0.9, '\x1b[B'), (0.8, '\r')] if args.engine == 'postgres' else [(0.9, '\x1b[B'), (0.7, '\x1b[A'), (0.7, '\r')]
steps = [('Database engine', engine_keys), ('Database name', [(0.25, c) for c in 'shop'] + [(0.7, '\r')])]
if args.paste_connection:
    steps.extend([('Paste a connection string', [(1.5, '\r')]), ('Input is hidden', [(0.8, '\x1b[200~' + pasted_connection + '\x1b[201~'), (1.0, '\r')])])
else:
    steps.extend([('Connect your database', [(1.5, '\r')])])
if args.integrated:
    steps.append(('Where should SchemaBot store its own data?', [(3.0, '\r')]))
else:
    steps.extend([('Where should SchemaBot store its own data?', [(2.0, '\x1b[B'), (1.5, '\r')]), ('Connect SchemaBot’s state database', [(1.5, '\r')])])

if args.engine == 'postgres':
    steps.append(('space select', [(0.8, ' '), (0.8, '\x1b[B'), (0.8, ' '), (1.0, '\r')]))
steps.append(('Review your setup', [(2.0, '\r')]))
if args.sample:
    arrows = [(0.6, '\x1b[B')] if args.engine == 'postgres' else []
    steps = [('What would you like to try?', [(0.8, '\x1b[B'), (0.8, '\r')]), ('Choose your sample database', arrows + [(0.8, '\r')])]
else:
    steps.insert(0, ('What would you like to try?', [(1.0, '\r')]))
# init ends by offering to connect GitHub. The walkthrough declines, since
# connecting opens a browser the recording cannot drive.
steps.append(('Connect GitHub so SchemaBot plans every pull request?', [(1.5, 'n'), (0.8, '\r')]))
pending = []
frames = []
text = ''
decoder = codecs.getincrementaldecoder('utf-8')('replace')
keyboard_escapes = KeyboardEscapeFilter()
seen = 0
start = time.monotonic()
try:
    while time.monotonic() - start < 90:
        if pending and time.monotonic() >= pending[0][0]:
            _, key = pending.pop(0)
            os.write(master, key.encode())
        ready, _, _ = select.select([master], [], [], .03)
        if ready:
            try:
                data = os.read(master, 65536)
            except OSError as exc:
                if exc.errno == errno.EIO:
                    break
                raise
            if not data:
                break
            chunk = decoder.decode(data)
            text += chunk
            if '\x1b]11;' in chunk:
                os.write(master, BACKGROUND_REPLY)
            stream.feed(keyboard_escapes.feed(chunk))
            visible = '\n'.join(screen.display)
            rows = []
            for row in range(screen.lines):
                spans = []
                for col in range(screen.columns):
                    cell = screen.buffer[row][col]
                    style = [cell.fg, cell.bold] + ([cell.bg] if cell.bg != 'default' else [])
                    if spans and spans[-1]['style'] == style:
                        spans[-1]['text'] += cell.data
                    else:
                        spans.append({'style': style, 'text': cell.data})
                while spans and not spans[-1]['text'].rstrip():
                    spans.pop()
                if spans:
                    spans[-1]['text'] = spans[-1]['text'].rstrip()
                rows.append(spans or [{'style': ['default', False], 'text': ' '}])
            frames.append({'time': round(time.monotonic() - start, 3), 'rows': rows})
            if not pending and seen < len(steps) and steps[seen][0] in visible:
                print('Recording:', steps[seen][0], flush=True)
                when = time.monotonic()
                for delay, key in steps[seen][1]:
                    when += delay
                    pending.append((when, key))
                seen += 1
        if process.poll() is not None and not ready:
            break
    if process.poll() is None:
        print('Last terminal screen:', '\n'.join(screen.display), flush=True)
    process.wait(timeout=5)
    if process.returncode:
        raise RuntimeError(text)
    schema_file = 'schema/public/users.sql' if args.engine == 'postgres' else 'schema/shop/users.sql'
    if args.sample:
        schema_file = schema_file.replace('users.sql', 'customers.sql')
    schema = work / schema_file
    before = schema.read_text()
    after = before.replace('varchar(255)', 'varchar(320)').replace('character varying(255)', 'character varying(320)')
    if before == after:
        raise RuntimeError('demo table does not have the expected email column')
    schema.write_text(after)
    plan_args = ['plan', '-s', 'schema', '-e', 'development']
    plan = subprocess.run([binary, *plan_args], cwd=work, env=env, text=True, capture_output=True, check=True)
    output = {'sample': args.sample, 'init_command': 'schemabot init', 'plan_command': 'schemabot ' + ' '.join(plan_args), 'engine': args.engine, 'schema_file': schema_file, 'wizard': '\n'.join(screen.display).strip(), 'wizard_frames': frames, 'diff': ''.join(difflib.unified_diff(before.splitlines(True), after.splitlines(True), fromfile=schema_file, tofile=schema_file)), 'plan': plan.stdout, 'plan_stderr': plan.stderr}
    if args.sample:
        apply_args = ['apply', '-s', 'schema', '-e', 'development']
        apply_frames, applied = record_apply([binary, *apply_args], work, env)
        clean_plan = subprocess.run([binary, *plan_args], cwd=work, env=env, text=True, capture_output=True, check=True, timeout=30)
        if 'ALTER TABLE' in clean_plan.stdout or 'no schema changes detected' not in clean_plan.stdout.lower():
            raise RuntimeError('Expected a clean plan after applying the sample change: ' + clean_plan.stdout)
        output.update(apply_command='schemabot ' + ' '.join(apply_args), apply=applied, apply_frames=apply_frames, clean_plan=clean_plan.stdout)
    # One generated frame per line keeps updates reviewable without expanding
    # every terminal cell into thousands of lines of JSON.
    fields = []
    for key, value in output.items():
        encoded = ('[\n' + ',\n'.join(json.dumps(frame, separators=(',', ':')) for frame in value) + '\n]') if key in ('wizard_frames', 'apply_frames') else json.dumps(value)
        fields.append(json.dumps(key) + ': ' + encoded)
    Path(args.output).write_text('{\n' + ',\n'.join(fields) + '\n}\n')
    print('\n'.join(screen.display))
    print(plan.stdout)
finally:
    os.close(master)
    if process.poll() is None:
        process.terminate()
        try:
            process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait(timeout=5)
    if args.sample:
        runtimes = list((work / 'home' / '.schemabot' / 'runtimes').glob('schemabot-sample-*'))
        for runtime in runtimes:
            subprocess.run([binary, 'local', 'stop', runtime.name], cwd=work, env=env, capture_output=True, timeout=35)
            subprocess.run(['docker', 'rm', '-fv', runtime.name], capture_output=True, timeout=35)
    else:
        subprocess.run([binary, 'local', 'stop', 'local'], cwd=work, env=env, capture_output=True, timeout=35)
    # Leave the private work directory for troubleshooting; no credentials are
    # copied to the committed recording (only environment-variable references).
    print('Private demo workspace:', work)
