package store

import (
	"os"
	"testing"

	"github.com/minimmit/minimmit/types"
)

func TestLevelDBStore_InitAndReload(t *testing.T) {
	// Create temp directory
	dir, err := os.MkdirTemp("", "leveldb-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	// Create config
	config := &types.Configuration{
		Epoch: 0,
		N:     4,
		F:     1,
		Members: []types.NodeID{0, 1, 2, 3},
		PublicKeys: map[types.NodeID][]byte{
			0: []byte("pk0"),
			1: []byte("pk1"),
			2: []byte("pk2"),
			3: []byte("pk3"),
		},
	}

	// Create store and initialize
	store1, err := NewLevelDBStore(dir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}

	if store1.IsInitialized() {
		t.Fatal("store should not be initialized yet")
	}

	if err := store1.InitGenesis(config); err != nil {
		t.Fatalf("failed to init genesis: %v", err)
	}

	if !store1.IsInitialized() {
		t.Fatal("store should be initialized")
	}

	// Verify genesis
	genesis := store1.GetLatestFinalized()
	if genesis == nil {
		t.Fatal("genesis should exist")
	}
	if genesis.Height != 0 {
		t.Errorf("genesis height should be 0, got %d", genesis.Height)
	}

	// Close store
	store1.Close()

	// Reopen and verify state persisted
	store2, err := NewLevelDBStore(dir)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer store2.Close()

	if !store2.IsInitialized() {
		t.Fatal("store should be initialized after reload")
	}

	loadedConfig := store2.LoadConfiguration()
	if loadedConfig == nil {
		t.Fatal("config should be loaded")
	}
	if loadedConfig.N != config.N {
		t.Errorf("config.N should be %d, got %d", config.N, loadedConfig.N)
	}

	loadedGenesis := store2.GetLatestFinalized()
	if loadedGenesis == nil {
		t.Fatal("genesis should be loaded")
	}
	if loadedGenesis.Hash() != genesis.Hash() {
		t.Error("genesis hash mismatch after reload")
	}
}

func TestLevelDBStore_AddBlock(t *testing.T) {
	dir, err := os.MkdirTemp("", "leveldb-test-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(dir)

	config := &types.Configuration{
		Epoch:   0,
		N:       4,
		F:       1,
		Members: []types.NodeID{0, 1, 2, 3},
		PublicKeys: map[types.NodeID][]byte{
			0: []byte("pk0"),
			1: []byte("pk1"),
			2: []byte("pk2"),
			3: []byte("pk3"),
		},
	}

	store, err := NewLevelDBStore(dir)
	if err != nil {
		t.Fatalf("failed to create store: %v", err)
	}
	defer store.Close()

	store.InitGenesis(config)

	// Add a block
	genesis := store.GetLatestFinalized()
	block := &types.Block{
		Height:     1,
		View:       1,
		Epoch:      0,
		ParentHash: genesis.Hash(),
		ProposerID: 0,
		Payload:    []byte("test"),
	}
	store.AddBlock(block)

	// Verify block is retrievable
	retrieved := store.GetBlock(block.Hash())
	if retrieved == nil {
		t.Fatal("block should be retrievable")
	}
	if retrieved.Height != block.Height {
		t.Errorf("block height mismatch: got %d, want %d", retrieved.Height, block.Height)
	}

	// Close and reopen
	store.Close()

	store2, err := NewLevelDBStore(dir)
	if err != nil {
		t.Fatalf("failed to reopen store: %v", err)
	}
	defer store2.Close()

	// Block should still be retrievable
	retrieved2 := store2.GetBlock(block.Hash())
	if retrieved2 == nil {
		t.Fatal("block should persist after reload")
	}
}
