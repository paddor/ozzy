#!/usr/bin/env bash
# Real Kafka clients against the Kafka gateway over TCP: franz-go and
# Sarama (Go), kafka-python and librdkafka through confluent-kafka (Python),
# and the Java client. Needs go, uv, mvn, and java.
set -euo pipefail
source "$(dirname "$0")/ozzy_tools.sh"
cd "$ozzy_repo_root"

ozzy_kafka_clients="$CARGO_TARGET_DIR/kafka-clients"
mkdir -p "$ozzy_kafka_clients"
(
    cd gateways/kafka/clients/go
    test -z "$(gofmt -l .)"
    go vet ./...
    go build -o "$ozzy_kafka_clients/go-clients" .
)
export UV_PROJECT_ENVIRONMENT="$ozzy_kafka_clients/python"
export UV_LINK_MODE="${UV_LINK_MODE:-copy}"
uv sync --project gateways/kafka/clients/python --locked --python "${OZZY_PYTHON_VERSION:-3.12}"
mvn -q -B -f gateways/kafka/clients/java/pom.xml dependency:build-classpath \
    "-Dmdep.outputFile=$ozzy_kafka_clients/java.classpath"
export OZZY_TEST_KAFKA_GO="$ozzy_kafka_clients/go-clients"
export OZZY_TEST_KAFKA_PYTHON="$UV_PROJECT_ENVIRONMENT/bin/python"
OZZY_TEST_KAFKA_JAVA_CLASSPATH="$(cat "$ozzy_kafka_clients/java.classpath")"
export OZZY_TEST_KAFKA_JAVA_CLASSPATH
./scripts/ozzy_cargo nextest run -p ozzy-kafka --features client-tests \
    --test ozzy_kafka_clients --profile extended --test-threads 1
