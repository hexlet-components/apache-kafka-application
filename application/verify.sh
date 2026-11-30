#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
expect_exit() {
	local expected="$1"
	shift
	local actual=0
	"$@" || actual=$?
	if [ "$actual" -ne "$expected" ]; then
		echo "expected exit $expected, received $actual" >&2
		exit 1
	fi
}
assert_sql() {
	local expected="$1" query="$2" actual
	actual=$(./lab sql -Atc "$query")
	if [ "$actual" != "$expected" ]; then
		echo "SQL expected $expected, received $actual" >&2
		exit 1
	fi
}
for language in go java python; do
	export KAFKA_TOPIC="pilot-$language-orders"
	export KAFKA_GROUP="pilot-$language-reader"
	echo "=== $language ==="
	./lab reset
	./lab "$language" send event-1 order-101 created
	./lab "$language" read 1
	expect_exit 1 ./lab "$language" consume 1 fail
	assert_sql 0 'SELECT count(*) FROM processed_events'
	assert_sql 0 'SELECT count(*) FROM order_results'
	expect_exit 23 ./lab "$language" consume 1 crash
	assert_sql 1 'SELECT sum(applied_count) FROM order_results'
	./lab "$language" consume 1
	./lab "$language" send event-1 order-101 created
	./lab "$language" consume 1
	assert_sql 1 'SELECT sum(applied_count) FROM order_results'
	./lab "$language" order event-2 order-102 created
	assert_sql 1 'SELECT count(*) FROM orders'
	assert_sql 1 'SELECT count(*) FROM outbox WHERE NOT published'
	expect_exit 24 ./lab "$language" relay crash
	assert_sql 1 'SELECT count(*) FROM outbox WHERE NOT published'
	./lab "$language" relay
	assert_sql 0 'SELECT count(*) FROM outbox WHERE NOT published'
	./lab "$language" consume 2
	assert_sql 2 'SELECT count(*) FROM processed_events'
	assert_sql 2 'SELECT sum(applied_count) FROM order_results'
	./lab "$language" order z-created order-103 created
	./lab "$language" order a-paid order-103 paid
	./lab "$language" relay
	./lab "$language" consume 2
	assert_sql 'paid|2' "SELECT status, applied_count FROM order_results WHERE order_id='order-103'"
	expect_exit 1 ./lab "$language" order event-2 order-rollback created
	assert_sql 0 "SELECT count(*) FROM orders WHERE order_id='order-rollback'"
	./lab status
	echo "PASS $language rollback, crash/restart, duplicate, outbox recovery, per-order sequence, outbox rollback"
done
