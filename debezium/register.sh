#!/bin/sh
apk add --no-cache curl

until curl -sf http://kafka-connect:8083/connectors; do
    echo "Waiting for Kafka Connect..."
    sleep 5
done

echo "Kafka Connect ready. Registering connector..."
curl -X POST \
    -H "Content-Type: application/json" \
    --data @/connector.json \
    http://kafka-connect:8083/connectors
echo ""
echo "Done."

