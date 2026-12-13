#!/bin/sh
set -eu
limit=102400
bad=0
for f in $(git ls-files); do
  [ "$f" = report/stock-proto-language-report.pdf ] && continue
  s=$(wc -c < "$f")
  if [ "$s" -gt "$limit" ]; then echo "too large: $f ($s bytes)"; bad=1; fi
done
exit $bad
