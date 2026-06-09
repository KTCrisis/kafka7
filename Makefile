# kafka7 POC — no local JDK required, Maven runs in Docker

MVN_IMAGE := maven:3-eclipse-temurin-17
MVN := docker run --rm -v $(PWD)/filter:/src -v $(HOME)/.m2:/root/.m2 -w /src $(MVN_IMAGE) mvn

.PHONY: build up down logs produce-ok produce-fail stub clean

build:
	$(MVN) -q package

up: build
	docker compose up -d

down:
	docker compose down

logs:
	docker compose logs -f kroxylicious

# Plain JSON without SR wire format → passes via allowUnframed
produce-ok:
	echo '{"hello":"kafka7"}' | docker compose exec -T kafka \
		/opt/kafka/bin/kafka-console-producer.sh \
		--bootstrap-server host.docker.internal:9192 --topic demo.unframed

# Fake SR wire format (magic 0x00 + schema id 42) → triggers an event7 verdict lookup
produce-fail:
	printf '\x00\x00\x00\x00\x2a{"framed":true}' | docker compose exec -T kafka \
		/opt/kafka/bin/kafka-console-producer.sh \
		--bootstrap-server host.docker.internal:9192 --topic demo.framed

# Minimal verdict stub on :8000 while the event7 endpoint doesn't exist.
# Schema id 42 FAILs, everything else PASSes — enough to demo both paths.
stub:
	python3 scripts/verdict_stub.py

clean:
	$(MVN) -q clean
	docker compose down -v
