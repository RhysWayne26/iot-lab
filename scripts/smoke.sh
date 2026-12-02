#!/bin/sh
set -eu

snapshot() {
    docker compose exec -T mongo mongosh --quiet 'mongodb://localhost:27017/iot?directConnection=true' --eval '
        print([
            db.readings.countDocuments({device_id: 42, published: true, processed: true}),
            db.alerts.countDocuments({device_id: 42, rule_id: "instant"}),
            db.alerts.countDocuments({device_id: 42, rule_id: "streak"})
        ].join(" "))
    '
}

before=$(snapshot)
set -- $before
expected="$(( $1 + 32 )) $(( $2 + 30 )) $(( $3 + 2 ))"

docker compose run --build --rm simulator -demo -rate=10

for attempt in $(seq 1 30); do
    actual=$(snapshot)
    if [ "$actual" = "$expected" ]; then
        printf 'OK: 32 readings, 30 instant alerts, 2 streak alerts\n'
        exit 0
    fi
    sleep 1
done

printf 'Expected final totals [%s], got [%s]\n' "$expected" "$actual" >&2
exit 1
