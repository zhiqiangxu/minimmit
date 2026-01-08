# Minimmit

A Go implementation of the [Minimmit](https://arxiv.org/pdf/2508.10862) Byzantine Fault Tolerant (BFT) consensus protocol.

## Overview

Minimmit is a view-based BFT consensus protocol that achieves:
- **Safety**: No two honest nodes finalize conflicting blocks
- **Liveness**: Blocks are eventually finalized under partial synchrony
- **Optimal resilience**: Tolerates up to f Byzantine faults with n >= 5f+1 nodes

## Key Concepts

### Certificates

| Certificate | Threshold | Purpose |
|-------------|-----------|---------|
| M-notarisation | 3f+1 votes | Triggers view advancement |
| L-notarisation | 4f+1 votes | Triggers block finalization |
| Nullification | 3f+1 nullifies | Triggers view change without block |

### Protocol Flow

1. **Propose**: Leader proposes a block for the current view
2. **Vote**: Nodes vote for valid proposals (proposal counts as proposer's vote)
3. **Notarise**: Collect votes to form M-notarisation (3f+1) or L-notarisation (4f+1)
4. **Finalize**: L-notarisation finalizes a block
5. **Nullify**: If no progress after 2Δ timeout, nodes send nullification

## Project Structure

```
minimmit/
├── cmd/node/          # Demo node application
├── consensus/         # Core consensus engine
│   ├── consensus.go   # Engine implementation
│   ├── node.go        # Node wrapper
│   └── consensus_test.go
├── internal/
│   ├── ed25519/       # Ed25519 signing
│   ├── network/       # Local transport for testing
│   └── store/         # Storage implementations
│       ├── memory.go  # In-memory store (testing)
│       └── leveldb.go # LevelDB store (production)
└── types/             # Core types and interfaces
```

## Usage

### Run Demo

```bash
# Run a 6-node cluster for 10 seconds
just demo

# Custom parameters
just demo-custom N=11 DELTA_MS=50 DURATION=30s

# Or directly with go
go run ./cmd/node -demo -n 6 -duration 10s
```

### Run Tests

```bash
# All tests
just test

# Short tests (skip extended)
just test-short

# With race detector
just test-race
```

## Configuration

| Parameter | Description | Default |
|-----------|-------------|---------|
| n | Total number of nodes | 6 |
| f | Byzantine fault tolerance (derived: (n-1)/5) | 1 |
| delta-ms | Network delay bound in milliseconds | 1000 |
| duration | Demo run duration | 30s |

## Architecture

### ValidatorSelector Interface

Pluggable leader selection and epoch management:

```go
type ValidatorSelector interface {
    GetLeader(view View, config *Configuration) NodeID
    ProcessBlock(block *Block, current *Configuration) *Configuration
}
```

### Store Interface

Pluggable storage with two implementations:

- **MemoryStore**: In-memory, suitable for testing
- **LevelDBStore**: Persistent, suitable for production

### Message Types

| Type | Description |
|------|-------------|
| Proposal | Block proposal from leader |
| Vote | Vote for a proposed block |
| Nullify | Nullification for view change |
| Certificate | Batch certificate (M/L-notarisation or nullification) |

## License

MIT
