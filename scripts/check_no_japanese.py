import re
import subprocess
import sys
import unicodedata

RANGES = [(0x3000, 0x30FF), (0x3400, 0x4DBF), (0x4E00, 0x9FFF), (0xF900, 0xFAFF), (0xFF00, 0xFFEF)]
PATTERN = re.compile("[" + "".join("%s-%s" % (chr(a), chr(b)) for a, b in RANGES) + "]")

ESCAPE = re.compile(
    r"\\N\{([^}]*)\}|\\u\{([0-9a-fA-F]{1,6})\}|\\u([0-9a-fA-F]{4})|\\U([0-9a-fA-F]{8})|&#[xX]([0-9a-fA-F]{1,6});|&#([0-9]{1,7});"
)


def decode(m):
    if m.group(0).startswith("\\N"):
        try:
            return unicodedata.lookup(m.group(1))
        except KeyError:
            return m.group(0)
    hex_digits = m.group(2) or m.group(3) or m.group(4) or m.group(5)
    code = int(hex_digits, 16) if hex_digits else int(m.group(6))
    if code > 0x10FFFF:
        return m.group(0)
    return chr(code)


def unescape(line):
    return ESCAPE.sub(decode, line)


def main():
    files = subprocess.run(["git", "ls-files", "-z"], capture_output=True, check=True).stdout.split(b"\0")
    bad = 0
    for raw in files:
        if not raw:
            continue
        path = raw.decode("utf-8")
        try:
            with open(path, encoding="utf-8") as f:
                text = f.read()
        except (UnicodeDecodeError, IsADirectoryError, FileNotFoundError):
            continue
        for no, line in enumerate(text.split("\n"), 1):
            if PATTERN.search(line) or PATTERN.search(unescape(line)):
                print("%s:%d: Japanese text" % (path, no))
                bad += 1
    if bad:
        print("%d line(s) contain Japanese characters; write English" % bad)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
