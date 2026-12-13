import os
import subprocess
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
CHECK = os.path.join(HERE, "check_no_japanese.py")

KANA = 0x767A
CASES = {
    "py_u4": 'x = "\\u%04x"\n' % KANA,
    "py_u4_upper": 'x = "\\u%04X"\n' % KANA,
    "py_U8": 'x = "\\U%08x"\n' % KANA,
    "py_named": 'x = "\\N{%s}"\n' % "HIRAGANA LETTER A",
    "rust_braced": 'let x = "\\u{%x}";\n' % KANA,
    "rust_braced_upper": 'let x = "\\u{%X}";\n' % KANA,
    "html_hex": "<p>&#x%x;</p>\n" % KANA,
    "html_hex_upper_x": "<p>&#X%x;</p>\n" % KANA,
    "html_dec": "<p>&#%d;</p>\n" % KANA,
    "literal": chr(KANA) + "\n",
    "edge_low": chr(0x3000) + "\n",
    "edge_kana_end": chr(0x30FF) + "\n",
    "edge_fullwidth_end": chr(0xFFEF) + "\n",
    "edge_escaped_low": "\\u%04x\n" % 0x3000,
    "edge_escaped_end": "\\u%04x\n" % 0x30FF,
}
CLEAN = {
    "latin_u4": 'x = "\\u00e9\\u00fc"\n',
    "latin_ext_a": 'x = "\\u%04x"\n' % 0x151,
    "latin_literal_ext_a": chr(0x151) + "\n",
    "py_named_latin": 'x = "\\N{%s}"\n' % "LATIN SMALL LETTER E WITH ACUTE",
    "py_named_unknown": 'x = "\\N{NO SUCH NAME}"\n',
    "rust_latin": 'let x = "\\u{e9}";\n',
    "html_latin": "<p>&#233; &#xe9;</p>\n",
    "out_of_range_braced": 'let x = "\\u{110000}";\n',
    "out_of_range_html": "<p>&#1114112;</p>\n",
    "out_of_range_U8": 'x = "\\U0011ffff"\n',
    "below_range": "\\u%04x " % 0x2FFF + chr(0x2FFF) + "\n",
    "above_kana_range": "\\u%04x " % 0x3100 + chr(0x3100) + "\n",
    "above_fullwidth_range": "\\u%04x " % 0xFFF0 + chr(0xFFF0) + "\n",
    "plain": "hello\n",
}


def run_in_repo(content):
    with tempfile.TemporaryDirectory() as d:
        subprocess.run(["git", "init", "-q"], cwd=d, check=True)
        with open(os.path.join(d, "f.txt"), "w", encoding="utf-8") as f:
            f.write(content)
        subprocess.run(["git", "add", "f.txt"], cwd=d, check=True)
        return subprocess.run([sys.executable, "-I", CHECK], cwd=d, capture_output=True, text=True).returncode


class CheckNoJapanese(unittest.TestCase):
    def test_flagged(self):
        for name, content in CASES.items():
            with self.subTest(name):
                self.assertEqual(run_in_repo(content), 1)

    def test_clean(self):
        for name, content in CLEAN.items():
            with self.subTest(name):
                self.assertEqual(run_in_repo(content), 0)


if __name__ == "__main__":
    unittest.main()
