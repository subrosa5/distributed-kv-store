.PHONY: build run-node1 run-node2 run-node3 cluster test clean

BIN_DIR := ./bin

build:
	@mkdir -p $(BIN_DIR)
	go build -o $(BIN_DIR)/node  ./cmd/node
	go build -o $(BIN_DIR)/kvctl ./cmd/kvctl
	@echo "Built: $(BIN_DIR)/node  $(BIN_DIR)/kvctl"

# ── Single-node (no peers) ───────────────────────────────────────────────────
dev:
	go run ./cmd/node --id=node1 --addr=:8001

# ── 3-node cluster (run each in a separate terminal) ────────────────────────
run-node1:
	go run ./cmd/node \
	  --id=node1 --addr=:8001 \
	  --peers="node2=http://localhost:8002,node3=http://localhost:8003" \
	  --data=./data

run-node2:
	go run ./cmd/node \
	  --id=node2 --addr=:8002 \
	  --peers="node1=http://localhost:8001,node3=http://localhost:8003" \
	  --data=./data

run-node3:
	go run ./cmd/node \
	  --id=node3 --addr=:8003 \
	  --peers="node1=http://localhost:8001,node2=http://localhost:8002" \
	  --data=./data

# ── Docker Compose ───────────────────────────────────────────────────────────
cluster:
	docker compose up --build

# ── Tests ────────────────────────────────────────────────────────────────────
test:
	go test ./... -v -race -timeout 30s

# ── CLI shortcuts ─────────────────────────────────────────────────────────────
get:
	./bin/kvctl --addr http://localhost:8001 get $(KEY)

set:
	./bin/kvctl --addr http://localhost:8001 set $(KEY) $(VAL)

status:
	./bin/kvctl --addr http://localhost:8001 status

clean:
	rm -rf $(BIN_DIR) ./data
