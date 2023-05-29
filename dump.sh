#!/bin/sh
ip=$1
port1=$2
port2=$3
pass=$4


# shellcheck disable=SC2112
function dump_rdb () {
	let ip=$1
	let port=$2
	let pass=$3
	echo "dump_rdb $ip $port start"
	/usr/local/redis/bin/redis-cli -h "$ip" -p "$port" -a "$pass" confxx set maxmemory-policy volatile-lru
	/usr/local/redis/bin/redis-cli -h "$ip" -p "$port" -a "$pass" --rdb "dump.rdb.$ip-$port" &
	sleep 1;
	/usr/local/redis/bin/redis-cli -h "$ip" -p "$port" -a "$pass" confxx set maxmemory-policy noeviction
	wait
	ls -lt "dump.rdb.$ip-$port"
	echo "dump_rdb $ip $port end"
}

for p in $(seq "$port1" "$port2")
do
	dump_rdb "$ip" "$p" "$pass"
done