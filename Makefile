# Spark Connect token + correlation-ID propagation PoC
#
# Typical first run:
#   ./install.sh && make build && make up && make demo

SHELL := /bin/bash

# Spark's own channel-level pre-shared key (PreSharedKeyAuthenticationInterceptor). The server
# gets it from compose.yaml, which carries the same default; this exports it for the host-side
# demo and tests. Without it the server answers "No authentication token provided", which sounds
# like it is about the user's token and is not. Keep the two defaults in step.
CONNECT_SHARED_SECRET ?= poc-shared-secret
export CONNECT_SHARED_SECRET
COMPOSE := docker compose

JAR_SRC := server/target/spark-connect-propagation-0.1.0.jar
JAR_DST := docker/spark/jars/spark-connect-propagation-0.1.0.jar

.DEFAULT_GOAL := help
.PHONY: help install jar client-jar client-rust polaris-image build up bootstrap seed ontop-metadata demo demo-jvm demo-rust demo-sparql console test-unit test test-jvm test-jvm-it test-rust test-rust-it test-container offline-bundle logs cid ps down clean

help: ## Show this help
	@echo "Spark Connect propagation PoC"
	@echo
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) \
	  | awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[1m%-15s\033[0m %s\n", $$1, $$2}'
	@echo

install: ## Check the toolchain and /etc/hosts aliases (prompts before anything privileged)
	@./install.sh

jar: ## Build the Java plugin jar and stage it for the image
	@mvn -q -f server/pom.xml package
	@mkdir -p docker/spark/jars
	@cp $(JAR_SRC) $(JAR_DST)
	@echo "staged $(JAR_DST)"

client-jar: ## Build the JVM client library and install it into the local Maven repo
	@mvn -q -f client-jvm/pom.xml install
	@echo "installed io.sparkconnect:spark-connect-propagation-client:0.1.0"

client-rust: ## Build the Rust client crate
	@cargo build --manifest-path client-rust/Cargo.toml

polaris-image: ## Build the AuthZEN Polaris fork's image, in a JDK 21 container (needed before `make up`)
	@./docker/polaris-authzen/build.sh

build: jar ## Build the plugin jar and the Spark image
	@$(COMPOSE) build

up: ## Start the whole stack and wait until Spark Connect is accepting connections
	@$(COMPOSE) up -d
	@echo "waiting for spark-connect to become healthy ..."
	@for i in $$(seq 1 90); do \
	  status=$$($(COMPOSE) ps --format json spark-connect 2>/dev/null | python3 -c 'import sys,json; print(json.loads(sys.stdin.read() or "{}").get("Health",""))' 2>/dev/null); \
	  if [ "$$status" = "healthy" ]; then echo "stack is up"; exit 0; fi; \
	  sleep 2; \
	done; \
	echo "spark-connect did not become healthy; try 'make logs'" >&2; exit 1
	@echo
	@echo "  Keycloak       http://keycloak:8080       (admin/admin)"
	@echo "  Polaris        http://polaris:8181"
	@echo "  MinIO console  http://minio:9001          (minio_root/m1n1opwd)"
	@echo "  Ontop SPARQL   http://localhost:8090      (VKG endpoint; needs 'make seed' first)"
	@echo "  SPARQL console http://localhost:3002      (browser UI for it; sign in as alice/bob)"
	@echo "  Marquez        http://localhost:3001      (lineage UI)"
	@echo "  OpenLineage    http://localhost:5000/api/v1/lineage"
	@echo "  Spark master   http://spark-master:8082"
	@echo "  Spark driver   http://spark-connect:4040"
	@echo "  Spark Connect  sc://spark-connect:15002"

bootstrap: ## Re-run the Polaris catalog/principal/grant bootstrap (idempotent)
	@$(COMPOSE) run --rm polaris-setup

seed: ## Create the demo tables as alice, through Spark Connect
	@$(COMPOSE) --profile tools build client
	@$(COMPOSE) run --rm client /work/tests/scenario.py

ontop-metadata: ## Re-extract docker/ontop/db-metadata.json from the live tables (as alice)
	@test -s docker/ontop/db-metadata.json.tmp && rm -f docker/ontop/db-metadata.json.tmp || true
	@$(COMPOSE) run --rm --no-deps --entrypoint /opt/ontop/extract-db-metadata.sh ontop \
	  > docker/ontop/db-metadata.json.tmp
	@python3 -m json.tool docker/ontop/db-metadata.json.tmp > /dev/null
	@mv docker/ontop/db-metadata.json.tmp docker/ontop/db-metadata.json
	@echo "wrote docker/ontop/db-metadata.json -- rebuild the image to pick it up"

demo: ## Interactive two-user walkthrough (device flow; opens a browser URL)
	@cd client && uv run python ../demo/demo.py

demo-jvm: client-jar ## The same walkthrough, driven by the JVM client instead of the Python one
	@mvn -q -f demo/java/pom.xml compile exec:exec

demo-rust: ## The same walkthrough again, driven by the Rust client
	@cargo run -q --manifest-path demo/rust/Cargo.toml

demo-sparql: ## The same two users asking the same questions in SPARQL, through Ontop
	@cd client && uv run python ../demo/sparql.py

console: ## Run the SPARQL console's dev server on http://localhost:3002 (needs bun)
	@cd sparql-console && bun install && bun run dev

test-unit: ## Fast client unit tests -- no stack, no docker, no network
	@cd client && uv run pytest ../tests/test_client_unit.py -q

test: ## Full suite on the host (needs ./install.sh for the /etc/hosts aliases)
	@cd client && uv run pytest ../tests -v

test-jvm: ## JVM client unit tests -- no stack, no docker, no network
	@mvn -q -f client-jvm/pom.xml test

test-jvm-it: ## JVM client against the live stack (needs make up and ./install.sh)
	@mvn -B -f client-jvm/pom.xml test -Pit

test-rust: ## Rust client unit tests -- no stack, no docker, no network
	@cargo test --manifest-path client-rust/Cargo.toml

test-rust-it: ## Rust client against the live stack (needs make up and ./install.sh)
	@cargo test --manifest-path client-rust/Cargo.toml -- --ignored

test-container: ## Full suite inside the compose network (no host setup needed)
	@$(COMPOSE) --profile tools build client
	@$(COMPOSE) run --rm --entrypoint python client -m pytest /work/tests -v

offline-bundle: ## Build a self-contained offline demo bundle (images included) under dist/offline
	@./offline/build-bundle.sh $(BUNDLE_ARGS)

logs: ## Follow logs from every service
	@$(COMPOSE) logs -f

cid: ## Trace one correlation ID across Spark Connect, Polaris and OpenFGA: make cid CID=<uuid>
	@test -n "$(CID)" || { echo "usage: make cid CID=<uuid>" >&2; exit 2; }
	@for svc in spark-connect polaris openfga; do \
	  echo "----- $$svc -----"; \
	  $(COMPOSE) logs --no-log-prefix $$svc 2>/dev/null | grep -aF "$(CID)" || echo "  (no match)"; \
	done

ps: ## Show service status
	@$(COMPOSE) ps

down: ## Stop the stack and remove volumes
	@$(COMPOSE) down -v --remove-orphans

clean: down ## Stop everything and remove build output
	@rm -rf server/target client-jvm/target client-rust/target demo/rust/target
	@rm -f docker/spark/jars/*.jar
	@echo "cleaned"
