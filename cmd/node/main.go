// Command node runs a Minimmit consensus node.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/minimmit/minimmit/consensus"
	"github.com/minimmit/minimmit/internal/ed25519"
	"github.com/minimmit/minimmit/internal/network"
	"github.com/minimmit/minimmit/internal/store"
	"github.com/minimmit/minimmit/types"
)

func main() {
	// Parse command-line flags
	var (
		n        = flag.Int("n", 6, "Total number of nodes (f derived as (n-1)/5)")
		deltaMs  = flag.Int("delta-ms", 1000, "Network delay bound in milliseconds")
		duration = flag.Duration("duration", 30*time.Second, "Duration to run the simulation")
		demo     = flag.Bool("demo", false, "Run a demo simulation")
	)
	flag.Parse()

	// Derive f from n
	f := (*n - 1) / 5

	if *demo {
		runDemo(*n, f, *deltaMs, *duration)
		return
	}

	fmt.Println("Minimmit Consensus Protocol")
	fmt.Println("===========================")
	fmt.Println()
	fmt.Printf("Configuration:\n")
	fmt.Printf("  n (total nodes):     %d\n", *n)
	fmt.Printf("  f (derived):         %d (from n >= 5f+1)\n", f)
	fmt.Printf("  M-threshold (3f+1):  %d\n", 3*f+1)
	fmt.Printf("  L-threshold (4f+1):  %d\n", 4*f+1)
	fmt.Printf("  Delta:               %d ms\n", *deltaMs)
	fmt.Println()

	fmt.Println("Use -demo flag to run a simulation")
	fmt.Println()
	fmt.Println("Example: go run ./cmd/node -demo -n 6 -duration 30s")
}

func runDemo(n, f, deltaMs int, duration time.Duration) {
	fmt.Println("Minimmit Consensus Demo")
	fmt.Println("=======================")
	fmt.Println()
	fmt.Printf("Configuration:\n")
	fmt.Printf("  n (total nodes):     %d\n", n)
	fmt.Printf("  f (derived):         %d\n", f)
	fmt.Printf("  M-threshold (3f+1):  %d\n", 3*f+1)
	fmt.Printf("  L-threshold (4f+1):  %d\n", 4*f+1)
	fmt.Printf("  Delta:               %d ms\n", deltaMs)
	fmt.Printf("  Duration:            %s\n", duration)
	fmt.Println()

	// Generate keys for all nodes
	keyReg := ed25519.NewKeyRegistry()
	if err := keyReg.GenerateKeys(n); err != nil {
		log.Fatalf("Failed to generate keys: %v", err)
	}

	// Build member list and public keys
	members := make([]types.NodeID, n)
	publicKeys := keyReg.GetPublicKeys()
	for i := 0; i < n; i++ {
		members[i] = types.NodeID(i)
	}

	// Create initial configuration
	config := types.NewConfiguration(0, members, publicKeys)

	// Create transports and connect them
	transports := make([]*network.LocalTransport, n)
	for i := 0; i < n; i++ {
		transports[i] = network.NewLocalTransport(types.NodeID(i))
	}
	network.ConnectAll(transports)

	// Create nodes
	signerFactory := &ed25519.SignerFactory{}
	verifierFactory := &ed25519.VerifierFactory{}
	nodes := make([]*consensus.Node, n)
	for i := 0; i < n; i++ {
		nodeID := types.NodeID(i)

		// Create and initialize store for this node
		nodeStore := store.NewMemoryStore()
		if err := nodeStore.InitGenesis(config); err != nil {
			log.Fatalf("Failed to init genesis for node %d: %v", i, err)
		}

		node, err := consensus.NewNode(nodeID, deltaMs,
			consensus.WithStore(nodeStore),
			consensus.WithTransport(transports[i]),
			consensus.WithKeyPair(keyReg.GetKeyPair(nodeID)),
			consensus.WithSignerFactory(signerFactory),
			consensus.WithVerifierFactory(verifierFactory),
			consensus.WithSelector(&fixedSelector{}),
		)
		if err != nil {
			log.Fatalf("Failed to create node %d: %v", i, err)
		}
		nodes[i] = node
	}

	// Track finalized blocks
	finalizedCount := make([]int, n)
	for i, node := range nodes {
		idx := i
		node.SetFinalizeCallback(func(block *types.Block) {
			finalizedCount[idx]++
			fmt.Printf("[Node %d] Finalized block at height %d (total: %d)\n",
				idx, block.Height, finalizedCount[idx])
		})
	}

	// Start all nodes
	fmt.Println("Starting cluster...")
	for i, node := range nodes {
		if err := node.Start(); err != nil {
			log.Fatalf("Failed to start node %d: %v", i, err)
		}
	}

	// Handle shutdown signals
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)

	// Run for duration or until interrupted
	fmt.Printf("\nRunning for %s (press Ctrl+C to stop early)...\n\n", duration)

	select {
	case <-sigCh:
		fmt.Println("\nReceived shutdown signal")
	case <-time.After(duration):
		fmt.Println("\nDuration elapsed")
	}

	// Stop all nodes
	fmt.Println("\nStopping cluster...")
	for _, node := range nodes {
		node.Stop()
	}

	// Print summary
	fmt.Println()
	fmt.Println("Summary")
	fmt.Println("=======")
	for i, node := range nodes {
		view, proposed, nullified, notarised := node.GetEngine().GetState()
		chain := node.GetStore().GetFinalizedChain()
		nodeConfig := node.GetConfiguration()
		fmt.Printf("Node %d: epoch=%d, view=%d, proposed=%v, nullified=%v, notarised=%v, finalized=%d blocks\n",
			i, nodeConfig.Epoch, view, proposed, nullified, notarised != nil, len(chain))
	}
}

// fixedSelector never changes the validator set.
type fixedSelector struct{}

func (s *fixedSelector) GetLeader(view types.View, config *types.Configuration) types.NodeID {
	if len(config.Members) == 0 {
		return 0
	}
	return config.Members[uint64(view)%uint64(len(config.Members))]
}

func (s *fixedSelector) ProcessBlock(block *types.Block, current *types.Configuration) *types.Configuration {
	return nil
}
