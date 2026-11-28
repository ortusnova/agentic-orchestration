#!/usr/bin/env bash
# Checks plan-graph.sh, the plan-store tracker's graph command, against a
# throwaway store repository, with planlib stubbed: it prints the graph
# planlib prints for the default branch's tip, with the arguments it was
# given; it refuses a tip that does not descend from the last one it
# printed a graph for, until that tip is accepted by name; and a failed
# planlib leaves the last tip as it was.
# check NAME CONDITION evaluates CONDITION here, so its expansions are quoted on purpose.
# shellcheck disable=SC2016,SC2034
set -euo pipefail

KIT=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
export GIT_CONFIG_GLOBAL=/dev/null ORTUS_NOVA_HOME=$tmp/home
g() { git -c user.name=t -c user.email=t@t -c init.defaultBranch=main "$@"; }
failed=0
ok() { echo "ok: $1"; }
fail() { echo "FAIL: $1"; failed=1; }
check() { if eval "$2"; then ok "$1"; else fail "$1"; fi; }

# planlib: prints the store's HEAD and its arguments, or fails when
# $tmp/planlib-fails exists.
cat > "$tmp/planlib" <<EOF
#!/usr/bin/env bash
[[ ! -e $tmp/planlib-fails ]] || exit 3
store= out=
args=("\$@")
while (( \$# )); do
  case \$1 in --store) store=\$2; shift ;; -o) out=\$2; shift ;; esac
  shift
done
printf '{"head":"%s","args":"%s"}\n' "\$(git -C "\$store" rev-parse HEAD)" "\${args[*]}" > "\$out"
EOF
chmod +x "$tmp/planlib"
export ORTUS_NOVA_PLANLIB=$tmp/planlib

g init -q --bare "$tmp/remote"
g clone -q "$tmp/remote" "$tmp/work" 2> /dev/null
commit() { echo "$1" > "$tmp/work/f"; g -C "$tmp/work" commit -qam "$1" 2> /dev/null || g -C "$tmp/work" commit -q --allow-empty -m "$1"; }
echo one > "$tmp/work/f"
g -C "$tmp/work" add f
g -C "$tmp/work" commit -qm one
g -C "$tmp/work" push -q origin main
first=$(g -C "$tmp/work" rev-parse HEAD)

out=$("$KIT/plan-graph.sh" "$tmp/remote" --root-key SHA256:x --repository sortie=o/sortie 2> "$tmp/err")
check "the first read prints the graph of the tip" '[[ $out == *"\"head\":\"$first\""* ]]'
check "planlib gets the store and the arguments" '[[ $out == *"graph --store $ORTUS_NOVA_HOME/plan-store/store --root-key SHA256:x --repository sortie=o/sortie"* ]]'
check "the tip is recorded as verified" '[[ $(cat "$ORTUS_NOVA_HOME/plan-store/verified-tip") == "$first" ]]'

commit two
g -C "$tmp/work" push -q origin main
second=$(g -C "$tmp/work" rev-parse HEAD)
out=$("$KIT/plan-graph.sh" "$tmp/remote" 2> "$tmp/err")
check "a descendant tip is read" '[[ $out == *"\"head\":\"$second\""* ]]'

# A force-push that rewrites the history.
g -C "$tmp/work" reset -q --hard "$first"
commit rewritten
g -C "$tmp/work" push -q --force origin main 2> /dev/null
rewritten=$(g -C "$tmp/work" rev-parse HEAD)
if "$KIT/plan-graph.sh" "$tmp/remote" > "$tmp/out" 2> "$tmp/err"; then rc=0; else rc=$?; fi
check "a rewritten history is refused" '(( rc != 0 )) && [[ ! -s $tmp/out ]]'
check "the refusal names the tip and how to accept it" 'grep -q "accept $rewritten" "$tmp/err"'
check "the verified tip stays" '[[ $(cat "$ORTUS_NOVA_HOME/plan-store/verified-tip") == "$second" ]]'

if "$KIT/plan-graph.sh" accept deadbeef 2> "$tmp/err"; then rc=0; else rc=$?; fi
check "accept refuses a short id" '(( rc != 0 ))'
"$KIT/plan-graph.sh" accept "$rewritten" 2> "$tmp/err"
out=$("$KIT/plan-graph.sh" "$tmp/remote" 2> "$tmp/err")
check "an accepted tip is read" '[[ $out == *"\"head\":\"$rewritten\""* ]]'

commit three
g -C "$tmp/work" push -q origin main
touch "$tmp/planlib-fails"
if "$KIT/plan-graph.sh" "$tmp/remote" > "$tmp/out" 2> "$tmp/err"; then rc=0; else rc=$?; fi
check "a failed planlib fails the command and prints nothing" '(( rc != 0 )) && [[ ! -s $tmp/out ]]'
check "a failed planlib leaves the verified tip" '[[ $(cat "$ORTUS_NOVA_HOME/plan-store/verified-tip") == "$rewritten" ]]'

exit "$failed"
