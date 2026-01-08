package consensus

import (
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/minimmit/minimmit/internal/ed25519"
	"github.com/minimmit/minimmit/internal/network"
	"github.com/minimmit/minimmit/internal/store"
	"github.com/minimmit/minimmit/types"
)

// =============================================================================
// Test Helpers
// =============================================================================

// CryptoProvider bundles all crypto-related factories needed by the consensus.
type CryptoProvider struct {
	KeyRegistry     types.KeyRegistry
	SignerFactory   types.SignerFactory
	VerifierFactory types.VerifierFactory
}

// newTestCryptoProvider creates a CryptoProvider using Ed25519 for tests.
func newTestCryptoProvider() *CryptoProvider {
	return &CryptoProvider{
		KeyRegistry:     ed25519.NewKeyRegistry(),
		SignerFactory:   &ed25519.SignerFactory{},
		VerifierFactory: &ed25519.VerifierFactory{},
	}
}

// fixedSelectorFactory returns a factory that creates FixedSelectors.
func fixedSelectorFactory() func() types.ValidatorSelector {
	return func() types.ValidatorSelector {
		return NewFixedSelector()
	}
}

// =============================================================================
// Test Types
// =============================================================================

// JoinRequest represents a request to join the validator set.
type JoinRequest struct {
	NodeID    types.NodeID
	PublicKey []byte
}

// =============================================================================
// Test Selectors (ValidatorSelector implementations for testing)
// =============================================================================

// FixedSelector never changes the validator set.
type FixedSelector struct{}

// NewFixedSelector creates a new fixed selector.
func NewFixedSelector() *FixedSelector {
	return &FixedSelector{}
}

// GetLeader implements ValidatorSelector.
func (s *FixedSelector) GetLeader(view types.View, config *types.Configuration) types.NodeID {
	if len(config.Members) == 0 {
		return 0
	}
	return config.Members[uint64(view)%uint64(len(config.Members))]
}

// ProcessBlock implements ValidatorSelector.
func (s *FixedSelector) ProcessBlock(block *types.Block, current *types.Configuration) *types.Configuration {
	return nil // never change
}

// IntervalSelector changes epochs at fixed block height intervals.
// It processes JoinRequest and LeaveRequest from block payloads.
type IntervalSelector struct {
	// Interval is the number of blocks between epoch changes.
	Interval uint64

	// PendingJoins are join requests waiting to be processed.
	PendingJoins []*JoinRequest

	// PendingLeaves are leave requests waiting to be processed.
	PendingLeaves []types.NodeID

	mu sync.Mutex
}

// NewIntervalSelector creates a new interval-based selector.
func NewIntervalSelector(interval uint64) *IntervalSelector {
	return &IntervalSelector{
		Interval:      interval,
		PendingJoins:  make([]*JoinRequest, 0),
		PendingLeaves: make([]types.NodeID, 0),
	}
}

// GetLeader implements ValidatorSelector.
func (s *IntervalSelector) GetLeader(view types.View, config *types.Configuration) types.NodeID {
	if len(config.Members) == 0 {
		return 0
	}
	return config.Members[uint64(view)%uint64(len(config.Members))]
}

// ProcessBlock implements ValidatorSelector.
func (s *IntervalSelector) ProcessBlock(block *types.Block, current *types.Configuration) *types.Configuration {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Extract join/leave requests from block payload
	s.extractRequests(block)

	// Check if it's time for epoch change
	if block.Height > 0 && block.Height%s.Interval == 0 && s.hasPendingChanges() {
		return s.buildNewConfig(current)
	}

	return nil
}

// extractRequests parses join/leave requests from block payload.
func (s *IntervalSelector) extractRequests(block *types.Block) {
	var payload struct {
		Joins  []*JoinRequest `json:"joins,omitempty"`
		Leaves []types.NodeID       `json:"leaves,omitempty"`
	}

	if err := json.Unmarshal(block.Payload, &payload); err != nil {
		return
	}

	s.PendingJoins = append(s.PendingJoins, payload.Joins...)
	s.PendingLeaves = append(s.PendingLeaves, payload.Leaves...)
}

// hasPendingChanges returns true if there are pending join/leave requests.
func (s *IntervalSelector) hasPendingChanges() bool {
	return len(s.PendingJoins) > 0 || len(s.PendingLeaves) > 0
}

// buildNewConfig creates a new configuration from pending changes.
func (s *IntervalSelector) buildNewConfig(current *types.Configuration) *types.Configuration {
	members := make([]types.NodeID, 0, len(current.Members))
	publicKeys := make(map[types.NodeID][]byte)

	leaveSet := make(map[types.NodeID]bool)
	for _, nodeID := range s.PendingLeaves {
		leaveSet[nodeID] = true
	}

	for _, nodeID := range current.Members {
		if !leaveSet[nodeID] {
			members = append(members, nodeID)
			publicKeys[nodeID] = current.PublicKeys[nodeID]
		}
	}

	for _, join := range s.PendingJoins {
		exists := false
		for _, m := range members {
			if m == join.NodeID {
				exists = true
				break
			}
		}
		if !exists {
			members = append(members, join.NodeID)
			publicKeys[join.NodeID] = join.PublicKey
		}
	}

	s.PendingJoins = s.PendingJoins[:0]
	s.PendingLeaves = s.PendingLeaves[:0]

	return types.NewConfiguration(current.Epoch+1, members, publicKeys)
}

// AddJoinRequest adds a join request to pending.
func (s *IntervalSelector) AddJoinRequest(req *JoinRequest) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.PendingJoins = append(s.PendingJoins, req)
}

// AddLeaveRequest adds a leave request to pending.
func (s *IntervalSelector) AddLeaveRequest(nodeID types.NodeID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.PendingLeaves = append(s.PendingLeaves, nodeID)
}

// =============================================================================
// Test Cluster (for setting up multiple nodes in tests)
// =============================================================================

// Cluster represents a cluster of Minimmit nodes for testing.
type Cluster struct {
	Nodes         []*Node
	Configuration *types.Configuration
	KeyReg        types.KeyRegistry
	DeltaMs       int
}

// NewCluster creates a new cluster of n nodes for local testing.
// F is derived automatically: f = (n-1)/5
// cryptoProvider and selectorFactory must not be nil.
func NewCluster(n int, deltaMs int, cryptoProvider *CryptoProvider, selectorFactory func() types.ValidatorSelector) (*Cluster, error) {
	if n < 1 {
		return nil, fmt.Errorf("n must be at least 1")
	}
	if cryptoProvider == nil {
		return nil, fmt.Errorf("cryptoProvider must not be nil")
	}
	if cryptoProvider.KeyRegistry == nil {
		return nil, fmt.Errorf("cryptoProvider.KeyRegistry must not be nil")
	}
	if cryptoProvider.SignerFactory == nil {
		return nil, fmt.Errorf("cryptoProvider.SignerFactory must not be nil")
	}
	if cryptoProvider.VerifierFactory == nil {
		return nil, fmt.Errorf("cryptoProvider.VerifierFactory must not be nil")
	}
	if selectorFactory == nil {
		return nil, fmt.Errorf("selectorFactory must not be nil")
	}

	// Generate keys for all nodes
	keyReg := cryptoProvider.KeyRegistry
	if err := keyReg.GenerateKeys(n); err != nil {
		return nil, err
	}

	// Build member list and public keys
	members := make([]types.NodeID, n)
	publicKeys := keyReg.GetPublicKeys()
	for i := 0; i < n; i++ {
		members[i] = types.NodeID(i)
	}

	// Create initial configuration (f derived from n)
	initialConfig := types.NewConfiguration(0, members, publicKeys)

	// Validate
	if initialConfig.N < 5*initialConfig.F+1 {
		return nil, fmt.Errorf("n=%d too small for f=%d (need n >= %d)", n, initialConfig.F, 5*initialConfig.F+1)
	}

	// Create transports
	transports := make([]*network.LocalTransport, n)
	for i := 0; i < n; i++ {
		transports[i] = network.NewLocalTransport(types.NodeID(i))
	}
	network.ConnectAll(transports)

	// Create nodes
	nodes := make([]*Node, n)
	for i := 0; i < n; i++ {
		nodeID := types.NodeID(i)

		// Create and initialize store for this node
		nodeStore := store.NewMemoryStore()
		if err := nodeStore.InitGenesis(initialConfig); err != nil {
			return nil, fmt.Errorf("failed to init genesis for node %d: %w", i, err)
		}

		opts := []NodeOption{
			WithStore(nodeStore),
			WithTransport(transports[i]),
			WithKeyPair(keyReg.GetKeyPair(nodeID)),
			WithSignerFactory(cryptoProvider.SignerFactory),
			WithVerifierFactory(cryptoProvider.VerifierFactory),
			WithSelector(selectorFactory()),
		}

		node, err := NewNode(nodeID, deltaMs, opts...)
		if err != nil {
			return nil, fmt.Errorf("failed to create node %d: %w", i, err)
		}
		nodes[i] = node
	}

	return &Cluster{
		Nodes:         nodes,
		Configuration: initialConfig,
		KeyReg:        keyReg,
		DeltaMs:       deltaMs,
	}, nil
}

// Start starts all nodes in the cluster.
func (c *Cluster) Start() error {
	for i, node := range c.Nodes {
		if err := node.Start(); err != nil {
			return fmt.Errorf("failed to start node %d: %w", i, err)
		}
	}
	return nil
}

// Stop stops all nodes in the cluster.
func (c *Cluster) Stop() {
	for _, node := range c.Nodes {
		node.Stop()
	}
}

// =============================================================================
// Tests
// =============================================================================

func TestClusterBasic(t *testing.T) {
	// Create a cluster with 6 nodes
	// 6 nodes -> f = (6-1)/5 = 1
	cluster, err := NewCluster(6, 100, newTestCryptoProvider(), fixedSelectorFactory()) // 100ms delta
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	// Track finalized blocks
	var mu sync.Mutex
	finalized := make(map[int]int)

	for i, node := range cluster.Nodes {
		idx := i
		node.SetFinalizeCallback(func(block *types.Block) {
			mu.Lock()
			finalized[idx]++
			mu.Unlock()
		})
	}

	// Start cluster
	if err := cluster.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	// Run for a few seconds
	time.Sleep(3 * time.Second)

	// Stop cluster
	cluster.Stop()

	// Check that blocks were finalized
	mu.Lock()
	defer mu.Unlock()

	t.Logf("Finalized blocks per node: %v", finalized)

	for i := range cluster.Nodes {
		if finalized[i] == 0 {
			t.Errorf("Node %d did not finalize any blocks", i)
		}
	}
}

func TestClusterViewProgression(t *testing.T) {
	cluster, err := NewCluster(6, 50, newTestCryptoProvider(), fixedSelectorFactory()) // 50ms delta for faster test
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	if err := cluster.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	// Run for a few seconds
	time.Sleep(2 * time.Second)

	// Check view progression
	for i, node := range cluster.Nodes {
		view := node.GetEngine().GetView()
		if view <= 1 {
			t.Errorf("Node %d view did not progress: %d", i, view)
		}
		t.Logf("Node %d at view %d", i, view)
	}

	cluster.Stop()
}

func TestConfigurationDerivation(t *testing.T) {
	tests := []struct {
		name   string
		n      int
		wantF  int
		wantM  int // 3f+1
		wantL  int // 4f+1
	}{
		{name: "n=6", n: 6, wantF: 1, wantM: 4, wantL: 5},
		{name: "n=11", n: 11, wantF: 2, wantM: 7, wantL: 9},
		{name: "n=16", n: 16, wantF: 3, wantM: 10, wantL: 13},
		{name: "n=21", n: 21, wantF: 4, wantM: 13, wantL: 17},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			members := make([]types.NodeID, tt.n)
			publicKeys := make(map[types.NodeID][]byte)
			for i := 0; i < tt.n; i++ {
				members[i] = types.NodeID(i)
				publicKeys[types.NodeID(i)] = make([]byte, 32)
			}

			config := types.NewConfiguration(0, members, publicKeys)

			if config.F != tt.wantF {
				t.Errorf("F: got %d, want %d", config.F, tt.wantF)
			}
			if config.MThreshold() != tt.wantM {
				t.Errorf("MThreshold: got %d, want %d", config.MThreshold(), tt.wantM)
			}
			if config.LThreshold() != tt.wantL {
				t.Errorf("LThreshold: got %d, want %d", config.LThreshold(), tt.wantL)
			}
		})
	}
}

func TestThresholds(t *testing.T) {
	tests := []struct {
		n              int
		wantF          int
		wantM          int // 3f+1
		wantL          int // 4f+1
		wantConflict   int // 2f+1
	}{
		{n: 6, wantF: 1, wantM: 4, wantL: 5, wantConflict: 3},
		{n: 11, wantF: 2, wantM: 7, wantL: 9, wantConflict: 5},
		{n: 16, wantF: 3, wantM: 10, wantL: 13, wantConflict: 7},
	}

	for _, tt := range tests {
		members := make([]types.NodeID, tt.n)
		publicKeys := make(map[types.NodeID][]byte)
		for i := 0; i < tt.n; i++ {
			members[i] = types.NodeID(i)
			publicKeys[types.NodeID(i)] = make([]byte, 32)
		}

		config := types.NewConfiguration(0, members, publicKeys)

		if got := config.MThreshold(); got != tt.wantM {
			t.Errorf("MThreshold() for n=%d: got %d, want %d", tt.n, got, tt.wantM)
		}

		if got := config.LThreshold(); got != tt.wantL {
			t.Errorf("LThreshold() for n=%d: got %d, want %d", tt.n, got, tt.wantL)
		}

		if got := config.ConflictThreshold(); got != tt.wantConflict {
			t.Errorf("ConflictThreshold() for n=%d: got %d, want %d", tt.n, got, tt.wantConflict)
		}
	}
}

func TestBlockHash(t *testing.T) {
	block1 := &types.Block{
		Height:     1,
		View:       1,
		ParentHash: types.EmptyHash,
		ProposerID: 0,
		Payload:    []byte("test"),
	}

	block2 := &types.Block{
		Height:     1,
		View:       1,
		ParentHash: types.EmptyHash,
		ProposerID: 0,
		Payload:    []byte("test"),
	}

	block3 := &types.Block{
		Height:     1,
		View:       2, // Different view
		ParentHash: types.EmptyHash,
		ProposerID: 0,
		Payload:    []byte("test"),
	}

	// Same content should produce same hash
	if block1.Hash() != block2.Hash() {
		t.Error("Identical blocks should have same hash")
	}

	// Different content should produce different hash
	if block1.Hash() == block3.Hash() {
		t.Error("Different blocks should have different hash")
	}
}

func TestValidatorSelector(t *testing.T) {
	// Test FixedSelector
	fixed := NewFixedSelector()
	members := []types.NodeID{0, 1, 2, 3, 4, 5}
	publicKeys := make(map[types.NodeID][]byte)
	for _, id := range members {
		publicKeys[id] = make([]byte, 32)
	}
	config := types.NewConfiguration(0, members, publicKeys)

	block := &types.Block{Height: 100}
	result := fixed.ProcessBlock(block, config)
	if result != nil {
		t.Error("FixedSelector should always return nil")
	}

	// Test IntervalSelector
	interval := NewIntervalSelector(10) // Every 10 blocks
	interval.AddJoinRequest(&JoinRequest{
		NodeID:    6,
		PublicKey: make([]byte, 32),
	})

	// Block at height 9 - no change
	block9 := &types.Block{Height: 9}
	result9 := interval.ProcessBlock(block9, config)
	if result9 != nil {
		t.Error("IntervalSelector should not change at height 9")
	}

	// Block at height 10 - should trigger change
	block10 := &types.Block{Height: 10}
	result10 := interval.ProcessBlock(block10, config)
	if result10 == nil {
		t.Error("IntervalSelector should change at height 10")
	}
	if result10 != nil && result10.N != 7 {
		t.Errorf("New config should have 7 nodes, got %d", result10.N)
	}
}

// =============================================================================
// SAFETY TESTS
// =============================================================================

// TestSafety_NoConflictingFinalizedBlocks verifies that all honest nodes
// finalize the same block at each height (no forks in finalized chain).
// This is the core safety property of BFT consensus.
func TestSafety_NoConflictingFinalizedBlocks(t *testing.T) {
	cluster, err := NewCluster(6, 50, newTestCryptoProvider(), fixedSelectorFactory()) // n=6, f=1
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	// Track finalized blocks per node: nodeID -> height -> blockHash
	var mu sync.Mutex
	finalizedByNode := make(map[int]map[uint64]types.Hash)
	for i := 0; i < 6; i++ {
		finalizedByNode[i] = make(map[uint64]types.Hash)
	}

	for i, node := range cluster.Nodes {
		idx := i
		node.SetFinalizeCallback(func(block *types.Block) {
			mu.Lock()
			finalizedByNode[idx][block.Height] = block.Hash()
			mu.Unlock()
		})
	}

	if err := cluster.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	// Run long enough to finalize multiple blocks
	time.Sleep(3 * time.Second)
	cluster.Stop()

	// Verify safety: all nodes must have the same block hash at each height
	mu.Lock()
	defer mu.Unlock()

	// Find all heights that were finalized by any node
	allHeights := make(map[uint64]bool)
	for _, nodeBlocks := range finalizedByNode {
		for height := range nodeBlocks {
			allHeights[height] = true
		}
	}

	// For each height, verify all nodes that finalized it have the same hash
	for height := range allHeights {
		var expectedHash types.Hash
		firstNode := -1

		for nodeID, nodeBlocks := range finalizedByNode {
			if hash, ok := nodeBlocks[height]; ok {
				if firstNode == -1 {
					expectedHash = hash
					firstNode = nodeID
				} else if hash != expectedHash {
					t.Errorf("SAFETY VIOLATION: Height %d has conflicting blocks!\n"+
						"  Node %d finalized: %x\n"+
						"  Node %d finalized: %x",
						height, firstNode, expectedHash[:8], nodeID, hash[:8])
				}
			}
		}
	}

	t.Logf("Safety check passed: %d heights verified", len(allHeights))
}

// TestSafety_ChainConsistency verifies that finalized chains are consistent
// across all nodes (same parent-child relationships).
func TestSafety_ChainConsistency(t *testing.T) {
	cluster, err := NewCluster(6, 50, newTestCryptoProvider(), fixedSelectorFactory())
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	if err := cluster.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	time.Sleep(3 * time.Second)
	cluster.Stop()

	// Get finalized chains from all nodes
	var chains [][]*types.Block
	for _, node := range cluster.Nodes {
		chain := node.GetStore().GetFinalizedChain()
		chains = append(chains, chain)
	}

	// Find minimum chain length
	minLen := len(chains[0])
	for _, chain := range chains {
		if len(chain) < minLen {
			minLen = len(chain)
		}
	}

	if minLen < 2 {
		t.Fatalf("Chains too short for consistency check: minLen=%d", minLen)
	}

	// Verify all chains match up to minLen
	for height := 0; height < minLen; height++ {
		expectedHash := chains[0][height].Hash()
		for nodeID, chain := range chains {
			actualHash := chain[height].Hash()
			if actualHash != expectedHash {
				t.Errorf("Chain inconsistency at height %d: Node 0 has %x, Node %d has %x",
					height, expectedHash[:8], nodeID, actualHash[:8])
			}
		}
	}

	// Verify parent-child relationships
	for nodeID, chain := range chains {
		for i := 1; i < len(chain); i++ {
			if chain[i].ParentHash != chain[i-1].Hash() {
				t.Errorf("Node %d: Block at height %d has wrong parent hash", nodeID, i)
			}
		}
	}

	t.Logf("Chain consistency verified: %d blocks in common", minLen)
}

// =============================================================================
// LIVENESS TESTS
// =============================================================================

// TestLiveness_ProgressUnderNormalConditions verifies that the system
// continues to finalize blocks under normal operation.
func TestLiveness_ProgressUnderNormalConditions(t *testing.T) {
	cluster, err := NewCluster(6, 50, newTestCryptoProvider(), fixedSelectorFactory())
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	var mu sync.Mutex
	totalFinalized := 0

	for _, node := range cluster.Nodes {
		node.SetFinalizeCallback(func(block *types.Block) {
			mu.Lock()
			totalFinalized++
			mu.Unlock()
		})
	}

	if err := cluster.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	// Run for 2 seconds
	time.Sleep(2 * time.Second)
	cluster.Stop()

	mu.Lock()
	defer mu.Unlock()

	// With 6 nodes and 50ms delta, we should finalize many blocks
	// Each node should finalize at least some blocks
	expectedMin := 6 * 5 // At least 5 blocks per node
	if totalFinalized < expectedMin {
		t.Errorf("Liveness issue: only %d total finalizations (expected >= %d)",
			totalFinalized, expectedMin)
	}

	t.Logf("Liveness: %d total block finalizations across all nodes", totalFinalized)
}

// TestLiveness_ProgressWithSlowNodes verifies that consensus continues
// even when some nodes (up to f) are slow/unresponsive.
func TestLiveness_ProgressWithSlowNodes(t *testing.T) {
	cluster, err := NewCluster(6, 100, newTestCryptoProvider(), fixedSelectorFactory()) // n=6, f=1
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	// Track finalizations for honest (fast) nodes only
	var mu sync.Mutex
	honestFinalized := make(map[int]int)

	// Only start 5 nodes (simulating 1 crashed/slow node)
	for i := 0; i < 5; i++ {
		idx := i
		cluster.Nodes[i].SetFinalizeCallback(func(block *types.Block) {
			mu.Lock()
			honestFinalized[idx]++
			mu.Unlock()
		})
	}

	// Start only 5 out of 6 nodes
	for i := 0; i < 5; i++ {
		if err := cluster.Nodes[i].Start(); err != nil {
			t.Fatalf("Failed to start node %d: %v", i, err)
		}
	}
	// Node 5 is "crashed" - never started

	// Run for 3 seconds
	time.Sleep(3 * time.Second)

	// Stop running nodes
	for i := 0; i < 5; i++ {
		cluster.Nodes[i].Stop()
	}

	mu.Lock()
	defer mu.Unlock()

	// With f=1, we can tolerate 1 faulty node
	// The remaining 5 nodes should still make progress
	// 5 nodes >= 4f+1 = 5 (L-threshold), so finalization should work
	for i := 0; i < 5; i++ {
		if honestFinalized[i] == 0 {
			t.Errorf("Node %d did not finalize any blocks despite having quorum", i)
		}
	}

	total := 0
	for _, count := range honestFinalized {
		total += count
	}
	t.Logf("Liveness with 1 crashed node: %d total finalizations", total)
}

// TestLiveness_NullificationOnLeaderFailure verifies that the nullification
// mechanism allows progress when the leader fails to propose.
func TestLiveness_NullificationOnLeaderFailure(t *testing.T) {
	cluster, err := NewCluster(6, 100, newTestCryptoProvider(), fixedSelectorFactory()) // 100ms delta, so 2Δ = 200ms timeout
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	// Start all nodes except node 1 (leader for view 1)
	// This forces nullification of view 1
	for i := 0; i < 6; i++ {
		if i == 1 {
			continue // Don't start the leader for view 1
		}
		if err := cluster.Nodes[i].Start(); err != nil {
			t.Fatalf("Failed to start node %d: %v", i, err)
		}
	}

	// Wait for nullification timeout (2Δ = 200ms) plus some margin
	time.Sleep(500 * time.Millisecond)

	// Check that nodes have advanced past view 1 via nullification
	for i := 0; i < 6; i++ {
		if i == 1 {
			continue
		}
		view := cluster.Nodes[i].GetEngine().GetView()
		if view <= 1 {
			t.Errorf("Node %d stuck at view %d, nullification may have failed", i, view)
		}
	}

	// Let nodes continue making progress
	time.Sleep(1 * time.Second)

	// Stop all running nodes
	for i := 0; i < 6; i++ {
		if i != 1 {
			cluster.Nodes[i].Stop()
		}
	}

	// Verify the 5 running nodes made progress despite leader failure
	for i := 0; i < 6; i++ {
		if i == 1 {
			continue // Node 1 was never started
		}
		chain := cluster.Nodes[i].GetStore().GetFinalizedChain()
		if len(chain) <= 1 { // Only genesis
			t.Errorf("Node %d has no finalized blocks despite nullification", i)
		}
	}

	t.Logf("Nullification test passed: nodes progressed despite leader failure")
}

// TestLiveness_ViewSynchronization verifies that nodes eventually
// synchronize to the same view even if they start at different times.
func TestLiveness_ViewSynchronization(t *testing.T) {
	cluster, err := NewCluster(6, 50, newTestCryptoProvider(), fixedSelectorFactory())
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	// Start nodes with staggered delays
	for i := 0; i < 6; i++ {
		if err := cluster.Nodes[i].Start(); err != nil {
			t.Fatalf("Failed to start node %d: %v", i, err)
		}
		if i < 3 {
			time.Sleep(100 * time.Millisecond) // Stagger first 3 nodes
		}
	}

	// Let them run and synchronize
	time.Sleep(2 * time.Second)

	// Check view synchronization
	views := make([]types.View, 6)
	for i, node := range cluster.Nodes {
		views[i] = node.GetEngine().GetView()
	}

	cluster.Stop()

	// Views should be within a small range of each other
	minView, maxView := views[0], views[0]
	for _, v := range views {
		if v < minView {
			minView = v
		}
		if v > maxView {
			maxView = v
		}
	}

	// Allow for some view difference (e.g., 3 views)
	if maxView-minView > 3 {
		t.Errorf("Views not synchronized: min=%d, max=%d (diff=%d)",
			minView, maxView, maxView-minView)
	}

	t.Logf("View synchronization: min=%d, max=%d", minView, maxView)
}

// =============================================================================
// COMBINED SAFETY + LIVENESS TEST
// =============================================================================

// TestSafetyAndLiveness_ExtendedRun runs an extended test to verify
// both safety and liveness over a longer period.
func TestSafetyAndLiveness_ExtendedRun(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping extended test in short mode")
	}

	cluster, err := NewCluster(11, 30, newTestCryptoProvider(), fixedSelectorFactory()) // n=11, f=2 for stronger guarantees
	if err != nil {
		t.Fatalf("Failed to create cluster: %v", err)
	}

	var mu sync.Mutex
	finalizedByNode := make(map[int]map[uint64]types.Hash)
	for i := 0; i < 11; i++ {
		finalizedByNode[i] = make(map[uint64]types.Hash)
	}

	for i, node := range cluster.Nodes {
		idx := i
		node.SetFinalizeCallback(func(block *types.Block) {
			mu.Lock()
			finalizedByNode[idx][block.Height] = block.Hash()
			mu.Unlock()
		})
	}

	if err := cluster.Start(); err != nil {
		t.Fatalf("Failed to start cluster: %v", err)
	}

	// Run for 5 seconds
	time.Sleep(5 * time.Second)
	cluster.Stop()

	mu.Lock()
	defer mu.Unlock()

	// Safety check
	allHeights := make(map[uint64]bool)
	for _, nodeBlocks := range finalizedByNode {
		for height := range nodeBlocks {
			allHeights[height] = true
		}
	}

	safetyViolations := 0
	for height := range allHeights {
		var expectedHash types.Hash
		first := true
		for _, nodeBlocks := range finalizedByNode {
			if hash, ok := nodeBlocks[height]; ok {
				if first {
					expectedHash = hash
					first = false
				} else if hash != expectedHash {
					safetyViolations++
				}
			}
		}
	}

	if safetyViolations > 0 {
		t.Errorf("SAFETY VIOLATIONS: %d heights had conflicting blocks", safetyViolations)
	}

	// Liveness check: each node should have finalized at least 10 blocks
	for nodeID, blocks := range finalizedByNode {
		if len(blocks) < 10 {
			t.Errorf("Liveness issue: Node %d only finalized %d blocks", nodeID, len(blocks))
		}
	}

	t.Logf("Extended test: %d heights verified, 0 safety violations", len(allHeights))
}
