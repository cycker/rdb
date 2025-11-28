#!/bin/bash
# Redis 7.4 Hash 数据生成脚本
# 用于生成可能触发 Redis 7.4 新 hash 格式的数据

# 连接到 Redis（请根据实际情况修改连接信息）
REDIS_74_IP=${REDIS_74_IP:-127.0.0.1}
REDIS_74_PORT=${REDIS_74_PORT:-6479}
REDIS_74_PASS=${REDIS_74_PASS:-xx}
REDIS_CLI="redis-cli -h $REDIS_74_IP -p $REDIS_74_PORT -a $REDIS_74_PASS"
# 11. 测试 Redis 7.4 hash 字段过期时间功能
$REDIS_CLI CONFIG SET hash-max-listpack-entries 2
$REDIS_CLI DEL hash:expire:1
$REDIS_CLI HSET hash:expire:1 field1 "hello" field2 "world" field3 "baby"
$REDIS_CLI HEXPIRE hash:expire:1 36000 FIELDS 2 field1 field3
f=`openssl rand -base64 48 | tr -d /=+ | head -c 68`
v=`openssl rand -base64 48 | tr -d /=+ | head -c 68`
for i in `seq 1 100`
do
	$REDIS_CLI HSET hash_big $i_${f} v
done
$REDIS_CLI --rdb hash.rdb
