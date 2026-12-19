#!/usr/bin/env bash
# Runs a set of fake workers and keeps killing and restarting them, to test the
# gateway's failover under load. Point the gateway at the printed backend list
# and run loadgen against it while this runs.
#
# usage: scripts/chaos.sh [-n workers] [-p first-port] [-e kill-every] [-d downtime]
#                         [-t duration] [-s seed] [-- fakeworker flags]
# Times are in seconds. Every kill-every seconds one random running worker is
# killed (SIGKILL) and started again downtime seconds later. The same seed picks
# the same workers, so runs with different gateway settings can be compared.
set -euo pipefail

n=3 port=9001 every=10 down=5 duration=60 seed=
while getopts "n:p:e:d:t:s:" opt; do
	case $opt in
	n) n=$OPTARG ;;
	p) port=$OPTARG ;;
	e) every=$OPTARG ;;
	d) down=$OPTARG ;;
	t) duration=$OPTARG ;;
	s) seed=$OPTARG ;;
	*) sed -n '6,10p' "$0" >&2; exit 2 ;;
	esac
done
shift $((OPTIND - 1))
worker_flags=("$@")
[ -n "$seed" ] && RANDOM=$seed

cd "$(dirname "$0")/.."
bin=bin/fakeworker$(go env GOEXE)
go build -o "$bin" ./cmd/fakeworker

start=$(date +%s)
log() { echo "[chaos +$(($(date +%s) - start))s] $*" >&2; }

declare -a pids
run() {
	"$bin" -addr ":$(($port + $1))" "${worker_flags[@]}" 2>/dev/null &
	pids[$1]=$!
}

cleanup() {
	for pid in "${pids[@]}"; do
		[ "$pid" != 0 ] && kill -9 "$pid" 2>/dev/null || true
	done
}
trap cleanup EXIT

backends=()
for ((i = 0; i < n; i++)); do
	run "$i"
	backends+=("http://localhost:$(($port + i))")
done
log "started $n workers: $(IFS=,; echo "${backends[*]}")"

next_kill=$every
declare -a back_at
while (($(date +%s) - start < duration)); do
	now=$(($(date +%s) - start))
	for ((i = 0; i < n; i++)); do
		if [ "${pids[$i]}" = 0 ] && ((now >= back_at[i])); then
			run "$i"
			log "restarted worker :$(($port + i))"
		fi
	done
	if ((now >= next_kill)); then
		up=()
		for ((i = 0; i < n; i++)); do
			[ "${pids[$i]}" != 0 ] && up+=("$i")
		done
		if ((${#up[@]} > 0)); then
			i=${up[RANDOM % ${#up[@]}]}
			kill -9 "${pids[$i]}" 2>/dev/null || true
			wait "${pids[$i]}" 2>/dev/null || true
			pids[$i]=0
			back_at[$i]=$((now + down))
			log "killed worker :$(($port + i))"
		fi
		next_kill=$((next_kill + every))
	fi
	sleep 0.2
done
log "done"
