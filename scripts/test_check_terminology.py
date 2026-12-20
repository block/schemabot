"""Checks for scripts/check-terminology.sh. Run with python3 -B -m unittest discover -s scripts -p 'test_check_terminology.py'."""
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).with_name('check-terminology.sh')

AGENTS = """# AGENTS.md

**Terminology:** write the fix itself. Never write "ask whoever runs SchemaBot".

**Driver terminology:** a driver drives an apply.
"""


class HandoffTests(unittest.TestCase):
    """A message that sends the reader to another person fails the check,
    however the sentence is wrapped inside its paragraph."""

    def check(self, doc):
        with tempfile.TemporaryDirectory() as root:
            repo = Path(root)
            (repo / 'scripts').mkdir()
            shutil.copy(SCRIPT, repo / 'scripts' / 'check-terminology.sh')
            (repo / 'AGENTS.md').write_text(AGENTS)
            (repo / 'guide.md').write_text(doc)
            subprocess.run(['git', 'init', '-q'], cwd=repo, check=True)
            subprocess.run(['git', 'add', '.'], cwd=repo, check=True)
            return subprocess.run(['bash', 'scripts/check-terminology.sh'], cwd=repo, capture_output=True, text=True)

    def test_phrase_on_one_line_fails(self):
        result = self.check('The grant is missing. Ask whoever runs SchemaBot to add it.\n')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn('guide.md:1:', result.stdout)

    def test_phrase_wrapped_inside_a_paragraph_fails(self):
        result = self.check('The grant is missing. Ask whoever runs\nSchemaBot to add it.\n')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn('guide.md:1:', result.stdout)

    def test_admin_wrapped_inside_a_paragraph_fails(self):
        result = self.check('The grant is missing. Ask an\noperator to add it.\n')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn('guide.md:1:', result.stdout)

    def test_phrase_wrapped_inside_a_blockquote_fails(self):
        result = self.check('> The grant is missing. Ask whoever runs\n> SchemaBot to add it.\n')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn('guide.md:1:', result.stdout)

    def test_phrase_wrapped_inside_a_list_item_fails(self):
        result = self.check('- The grant is missing. Ask an\n  operator to add it.\n')
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn('guide.md:1:', result.stdout)

    def test_words_in_separate_blockquote_paragraphs_pass(self):
        result = self.check('> Ask whoever runs\n>\n> SchemaBot first.\n')
        self.assertEqual(result.returncode, 0, result.stdout)

    def test_words_in_separate_paragraphs_pass(self):
        result = self.check('Ask whoever runs\n\nSchemaBot first.\n')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

    def test_the_terminology_section_of_agents_md_is_exempt(self):
        result = self.check('Grant `SELECT` to the user, then plan again.\n')
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == '__main__':
    unittest.main()
