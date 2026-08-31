set -euo pipefail

member="${1:?member name is required}"
delay="${2:-90}"

if [ "$member" = "finish" ]; then
  printf 'loop-tracer: finish\n'
  exit 0
fi

command -v jq >/dev/null 2>&1 || {
  echo "loop-tracer: jq is not on PATH" >&2
  exit 2
}
command -v tickr-ctx >/dev/null 2>&1 || {
  echo "loop-tracer: tickr-ctx is not on PATH" >&2
  exit 2
}

context="${TICKR_LOOP_EXECUTION_CONTEXT:?Loop execution context is required}"
iteration="$(printf '%s' "$context" | jq -er '.iteration | select(. > 0)')"
printf 'loop-tracer: member=%s iteration=%s\n' "$member" "$iteration"
sleep "$delay"

if [ "$member" = "B" ] && [ "$iteration" -ge 2 ]; then
  tickr-ctx loop done
fi
