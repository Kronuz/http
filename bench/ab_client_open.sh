#!/bin/sh
# A/B of client_open_bench: this checkout against $JOB_REF_BASE's http_client.h, rounds interleaved, the
# base measured twice (base, base2) for the A/A spread.
#    ab_client_open.sh build            builds the fix and base arms
#    ab_client_open.sh run WORKLOAD COUNT ROUNDS
set -eu
root=$(pwd)
ab=$root/.scratch/ab
configure() { # SRC BUILD
	cmake -G Ninja -S "$1" -B "$2" -DCMAKE_BUILD_TYPE=Release -DHTTP_BUILD_SERVER=OFF -DFETCHCONTENT_BASE_DIR="$ab/deps" \
		-DFETCHCONTENT_UPDATES_DISCONNECTED=ON >/dev/null
	cmake --build "$2" --target client_open_bench
}
case $1 in
build)
	mkdir -p "$ab"
	configure "$root" "$ab/fix"
	rm -rf "$ab/src_base"
	mkdir -p "$ab/src_base"
	(cd "$root" && tar --exclude=.git --exclude=.scratch -cf - .) | (cd "$ab/src_base" && tar -xf -)
	cp "${JOB_REF_BASE:?}/http_client.h" "$ab/src_base/http_client.h"
	configure "$ab/src_base" "$ab/base"
	;;
run)
	workload=$2 count=$3 rounds=$4
	i=0
	while [ $i -lt "$rounds" ]; do
		case $((i % 3)) in
		0) order="fix base base2" ;;
		1) order="base base2 fix" ;;
		*) order="base2 fix base" ;;
		esac
		for arm in $order; do
			dir=$ab/${arm%2}
			[ "$arm" = fix ] && dir=$ab/fix
			printf '%s ' "$arm"
			"$dir/client_open_bench" "$workload" "$count"
		done
		i=$((i + 1))
	done
	;;
esac
