staged_timeout() {
  st_limit=$1
  st_load=$2
  st_metrics=$3
  shift 3
  "$@" &
  st_pid=$!
  st_started=
  st_deadline=$(( $(date +%s) + st_load ))
  while kill -0 "$st_pid" 2>/dev/null; do
    if [ -z "$st_started" ] && [ -s "$st_metrics" ] && head -n 1 "$st_metrics" | grep -q '"kind":"start"'; then
      st_started=1
      st_deadline=$(( $(date +%s) + st_limit ))
    fi
    if [ "$(date +%s)" -ge "$st_deadline" ]; then
      kill -TERM "$st_pid" 2>/dev/null
      wait "$st_pid" 2>/dev/null
      return 124
    fi
    sleep 1
  done
  wait "$st_pid"
}
