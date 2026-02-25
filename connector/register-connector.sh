#!/bin/bash
sleep 20
curl -X POST -H "Content-Type: application/json" \
--data @/connector/debezium-pg-connector.json \
http://connect:8083/connectors