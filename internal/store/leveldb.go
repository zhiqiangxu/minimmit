// Package store provides storage implementations for Minimmit consensus.
package store

import (
	"bytes"
	"encoding/binary"
	"encoding/gob"
	"fmt"
	"sync"

	"github.com/minimmit/minimmit/types"
	"github.com/syndtr/goleveldb/leveldb"
)

// Key prefixes for LevelDB
var (
	prefixConfig          = []byte("c")   // config
	prefixGenesis         = []byte("g")   // genesis block
	prefixBlock           = []byte("b:")  // b:<hash> -> block
	prefixFinalizedHeight = []byte("f:")  // f:<height> -> block hash
	prefixLNotarisation   = []byte("l:")  // l:<hash> -> L-notarisation
	keyLatestHeight       = []byte("h")   // latest finalized height
)

// LevelDBStore implements types.Store with LevelDB persistence.
// Critical data (config, genesis, finalized blocks) is persisted.
// Hot consensus state (votes, nullifies) is kept in memory.
type LevelDBStore struct {
	db *leveldb.DB

	// Cached from disk
	config  *types.Configuration
	genesis *types.Block

	// In-memory hot state (rebuilt on restart from peers)
	blocks             map[types.Hash]*types.Block
	proposals          map[types.View]*types.Block
	votes              map[types.View]map[types.Hash]map[types.NodeID]*types.Message
	nullifies          map[types.View]map[types.NodeID]*types.Message
	mNotarisations     map[types.View]*types.Certificate
	lNotarisations     map[types.Hash]*types.Certificate
	nullificationCerts map[types.View]*types.Certificate
	notarisedBlocks    map[types.Hash]*types.Block
	notarisedTip       *types.Block
	seenMessages       map[string]bool

	// Finalized chain (loaded from disk)
	finalizedChain []*types.Block

	mu sync.RWMutex
}

// NewLevelDBStore creates a new LevelDB-backed store.
// Opens existing database or creates new one at the given path.
func NewLevelDBStore(path string) (*LevelDBStore, error) {
	db, err := leveldb.OpenFile(path, nil)
	if err != nil {
		return nil, fmt.Errorf("failed to open leveldb: %w", err)
	}

	s := &LevelDBStore{
		db:                 db,
		blocks:             make(map[types.Hash]*types.Block),
		proposals:          make(map[types.View]*types.Block),
		votes:              make(map[types.View]map[types.Hash]map[types.NodeID]*types.Message),
		nullifies:          make(map[types.View]map[types.NodeID]*types.Message),
		mNotarisations:     make(map[types.View]*types.Certificate),
		lNotarisations:     make(map[types.Hash]*types.Certificate),
		nullificationCerts: make(map[types.View]*types.Certificate),
		notarisedBlocks:    make(map[types.Hash]*types.Block),
		seenMessages:       make(map[string]bool),
		finalizedChain:     make([]*types.Block, 0),
	}

	// Try to load existing state
	if err := s.loadFromDisk(); err != nil {
		db.Close()
		return nil, fmt.Errorf("failed to load state: %w", err)
	}

	return s, nil
}

// Close closes the database.
func (s *LevelDBStore) Close() error {
	return s.db.Close()
}

// loadFromDisk loads persisted state on startup.
func (s *LevelDBStore) loadFromDisk() error {
	// Load config
	configData, err := s.db.Get(prefixConfig, nil)
	if err == leveldb.ErrNotFound {
		// Not initialized yet
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to load config: %w", err)
	}

	var config types.Configuration
	if err := gobDecode(configData, &config); err != nil {
		return fmt.Errorf("failed to decode config: %w", err)
	}
	s.config = &config

	// Load genesis
	genesisData, err := s.db.Get(prefixGenesis, nil)
	if err != nil {
		return fmt.Errorf("failed to load genesis: %w", err)
	}

	var genesis types.Block
	if err := gobDecode(genesisData, &genesis); err != nil {
		return fmt.Errorf("failed to decode genesis: %w", err)
	}
	s.genesis = &genesis
	s.blocks[genesis.Hash()] = s.genesis

	// Load finalized chain
	heightData, err := s.db.Get(keyLatestHeight, nil)
	if err != nil && err != leveldb.ErrNotFound {
		return fmt.Errorf("failed to load latest height: %w", err)
	}

	if heightData != nil {
		latestHeight := binary.BigEndian.Uint64(heightData)

		// Load all finalized blocks in order
		for h := uint64(0); h <= latestHeight; h++ {
			key := append([]byte{}, prefixFinalizedHeight...)
			key = append(key, uint64ToBytes(h)...)

			hashData, err := s.db.Get(key, nil)
			if err != nil {
				return fmt.Errorf("failed to load finalized block at height %d: %w", h, err)
			}

			var hash types.Hash
			copy(hash[:], hashData)

			block, err := s.loadBlock(hash)
			if err != nil {
				return fmt.Errorf("failed to load block %x: %w", hash, err)
			}

			s.finalizedChain = append(s.finalizedChain, block)
			s.blocks[hash] = block
		}
	} else {
		// Only genesis
		s.finalizedChain = append(s.finalizedChain, s.genesis)
	}

	// Set notarised tip to finalized tip
	s.notarisedTip = s.finalizedChain[len(s.finalizedChain)-1]

	// L-notarisations are loaded on-demand from disk, not at startup

	return nil
}

func (s *LevelDBStore) loadBlock(hash types.Hash) (*types.Block, error) {
	key := append([]byte{}, prefixBlock...)
	key = append(key, hash[:]...)

	data, err := s.db.Get(key, nil)
	if err != nil {
		return nil, err
	}

	var block types.Block
	if err := gobDecode(data, &block); err != nil {
		return nil, err
	}

	return &block, nil
}

// InitGenesis initializes the store with a genesis configuration.
func (s *LevelDBStore) InitGenesis(config *types.Configuration) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.config != nil {
		return fmt.Errorf("store already initialized with configuration")
	}

	s.config = config
	s.genesis = types.GenesisBlock()
	s.blocks[s.genesis.Hash()] = s.genesis
	s.finalizedChain = append(s.finalizedChain, s.genesis)
	s.notarisedTip = s.genesis

	// Persist to disk
	batch := new(leveldb.Batch)

	configData, err := gobEncode(config)
	if err != nil {
		return fmt.Errorf("failed to encode config: %w", err)
	}
	batch.Put(prefixConfig, configData)

	genesisData, err := gobEncode(s.genesis)
	if err != nil {
		return fmt.Errorf("failed to encode genesis: %w", err)
	}
	batch.Put(prefixGenesis, genesisData)

	// Store genesis block
	genesisHash := s.genesis.Hash()
	blockKey := append([]byte{}, prefixBlock...)
	blockKey = append(blockKey, genesisHash[:]...)
	batch.Put(blockKey, genesisData)

	// Store finalized height mapping
	heightKey := append([]byte{}, prefixFinalizedHeight...)
	heightKey = append(heightKey, uint64ToBytes(0)...)
	batch.Put(heightKey, genesisHash[:])

	// Store latest height
	batch.Put(keyLatestHeight, uint64ToBytes(0))

	if err := s.db.Write(batch, nil); err != nil {
		return fmt.Errorf("failed to write genesis: %w", err)
	}

	return nil
}

// LoadConfiguration returns the current configuration.
func (s *LevelDBStore) LoadConfiguration() *types.Configuration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.config
}

// IsInitialized returns true if the store has been initialized.
func (s *LevelDBStore) IsInitialized() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.config != nil
}

// UpdateConfiguration updates the configuration (for epoch changes).
func (s *LevelDBStore) UpdateConfiguration(config *types.Configuration) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.config = config

	// Persist to disk
	configData, err := gobEncode(config)
	if err != nil {
		// Log error but don't fail - config will be reloaded on restart
		return
	}
	s.db.Put(prefixConfig, configData, nil)
}

// AddBlock adds a block to the store.
func (s *LevelDBStore) AddBlock(block *types.Block) {
	s.mu.Lock()
	defer s.mu.Unlock()

	hash := block.Hash()
	s.blocks[hash] = block
	s.proposals[block.View] = block

	// Persist block to disk
	blockData, err := gobEncode(block)
	if err != nil {
		return
	}

	key := append([]byte{}, prefixBlock...)
	key = append(key, hash[:]...)
	s.db.Put(key, blockData, nil)
}

// GetBlock returns a block by hash.
func (s *LevelDBStore) GetBlock(hash types.Hash) *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()

	// Check memory first
	if block := s.blocks[hash]; block != nil {
		return block
	}

	// Try disk
	block, err := s.loadBlock(hash)
	if err != nil {
		return nil
	}

	return block
}

// GetProposal returns the proposal for a view.
func (s *LevelDBStore) GetProposal(view types.View) *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.proposals[view]
}

// AddVote adds a vote message and returns any new certificates formed.
func (s *LevelDBStore) AddVote(msg *types.Message) (mCert, lCert *types.Certificate) {
	s.mu.Lock()
	defer s.mu.Unlock()

	view := msg.View
	blockHash := msg.BlockHash
	senderID := msg.SenderID

	// Initialize maps if needed
	if s.votes[view] == nil {
		s.votes[view] = make(map[types.Hash]map[types.NodeID]*types.Message)
	}
	if s.votes[view][blockHash] == nil {
		s.votes[view][blockHash] = make(map[types.NodeID]*types.Message)
	}

	// Don't add duplicate votes
	if _, exists := s.votes[view][blockHash][senderID]; exists {
		return nil, nil
	}

	s.votes[view][blockHash][senderID] = msg

	// Check for certificates
	voteCount := len(s.votes[view][blockHash])

	// M-notarisation (3f+1)
	if voteCount >= s.config.MThreshold() && s.mNotarisations[view] == nil {
		mCert = s.formCertificate(types.CertificateTypeMNotarisation, view, blockHash,
			s.votes[view][blockHash], s.config.MThreshold())
		s.mNotarisations[view] = mCert

		if block := s.blocks[blockHash]; block != nil {
			s.updateNotarisedChain(block)
		}
	}

	// L-notarisation (4f+1)
	if voteCount >= s.config.LThreshold() && s.lNotarisations[blockHash] == nil {
		lCert = s.formCertificate(types.CertificateTypeLNotarisation, view, blockHash,
			s.votes[view][blockHash], s.config.LThreshold())
		s.lNotarisations[blockHash] = lCert

		// Persist L-notarisation (proof of finality)
		certData, err := gobEncode(lCert)
		if err == nil {
			key := append([]byte{}, prefixLNotarisation...)
			key = append(key, blockHash[:]...)
			s.db.Put(key, certData, nil)
		}
	}

	return mCert, lCert
}

func (s *LevelDBStore) updateNotarisedChain(block *types.Block) {
	hash := block.Hash()
	s.notarisedBlocks[hash] = block

	if s.notarisedTip == nil {
		s.notarisedTip = block
		return
	}

	if block.ParentHash == s.notarisedTip.Hash() {
		s.notarisedTip = block
	} else if block.Height > s.notarisedTip.Height {
		if s.isValidChainToFinalized(block) {
			s.notarisedTip = block
		}
	}
}

func (s *LevelDBStore) isValidChainToFinalized(block *types.Block) bool {
	finalizedTip := s.finalizedChain[len(s.finalizedChain)-1]
	finalizedHash := finalizedTip.Hash()

	current := block
	for current != nil && current.Height > finalizedTip.Height {
		parent := s.blocks[current.ParentHash]
		if parent == nil {
			return false
		}
		if parent.Hash() != finalizedHash && s.notarisedBlocks[parent.Hash()] == nil {
			return false
		}
		current = parent
	}

	return current != nil && current.Hash() == finalizedHash
}

// AddNullify adds a nullify message and returns any new certificate.
func (s *LevelDBStore) AddNullify(msg *types.Message) *types.Certificate {
	s.mu.Lock()
	defer s.mu.Unlock()

	view := msg.View
	senderID := msg.SenderID

	if s.nullifies[view] == nil {
		s.nullifies[view] = make(map[types.NodeID]*types.Message)
	}

	if _, exists := s.nullifies[view][senderID]; exists {
		return nil
	}

	s.nullifies[view][senderID] = msg

	nullifyCount := len(s.nullifies[view])
	if nullifyCount >= s.config.MThreshold() && s.nullificationCerts[view] == nil {
		cert := s.formCertificate(types.CertificateTypeNullification, view, types.EmptyHash,
			s.nullifies[view], s.config.MThreshold())
		s.nullificationCerts[view] = cert
		return cert
	}

	return nil
}

func (s *LevelDBStore) formCertificate(certType types.CertificateType, view types.View, blockHash types.Hash,
	messages map[types.NodeID]*types.Message, threshold int) *types.Certificate {

	cert := &types.Certificate{
		Type:       certType,
		View:       view,
		BlockHash:  blockHash,
		Signers:    make([]types.NodeID, 0, threshold),
		Signatures: make([]types.Signature, 0, threshold),
	}

	count := 0
	for nodeID, msg := range messages {
		if count >= threshold {
			break
		}
		cert.Signers = append(cert.Signers, nodeID)
		cert.Signatures = append(cert.Signatures, msg.Signature)
		count++
	}

	return cert
}

// GetMNotarisation returns the M-notarisation for a view.
func (s *LevelDBStore) GetMNotarisation(view types.View) *types.Certificate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mNotarisations[view]
}

// GetLNotarisation returns the L-notarisation for a block.
func (s *LevelDBStore) GetLNotarisation(blockHash types.Hash) *types.Certificate {
	s.mu.RLock()
	// Check memory first
	if cert := s.lNotarisations[blockHash]; cert != nil {
		s.mu.RUnlock()
		return cert
	}
	s.mu.RUnlock()

	// Try disk
	cert, err := s.loadLNotarisation(blockHash)
	if err != nil {
		return nil
	}

	// Cache in memory
	s.mu.Lock()
	s.lNotarisations[blockHash] = cert
	s.mu.Unlock()

	return cert
}

func (s *LevelDBStore) loadLNotarisation(blockHash types.Hash) (*types.Certificate, error) {
	key := append([]byte{}, prefixLNotarisation...)
	key = append(key, blockHash[:]...)

	data, err := s.db.Get(key, nil)
	if err != nil {
		return nil, err
	}

	var cert types.Certificate
	if err := gobDecode(data, &cert); err != nil {
		return nil, err
	}

	return &cert, nil
}

// GetNullification returns the nullification certificate for a view.
func (s *LevelDBStore) GetNullification(view types.View) *types.Certificate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nullificationCerts[view]
}

// HasMNotarisation checks if an M-notarisation exists for a view.
func (s *LevelDBStore) HasMNotarisation(view types.View) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mNotarisations[view] != nil
}

// HasNullification checks if a nullification exists for a view.
func (s *LevelDBStore) HasNullification(view types.View) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nullificationCerts[view] != nil
}

// FinalizeBlock marks a block and ancestors as finalized.
func (s *LevelDBStore) FinalizeBlock(block *types.Block) []*types.Block {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Check if already finalized
	for _, b := range s.finalizedChain {
		if b.Hash() == block.Hash() {
			return nil
		}
	}

	// Collect chain
	finalizedTip := s.finalizedChain[len(s.finalizedChain)-1]
	chain := s.collectChain(block, finalizedTip.Hash())

	if len(chain) == 0 {
		return nil
	}

	// Find max view for cleanup
	var maxFinalizedView types.View
	for _, b := range chain {
		if b.View > maxFinalizedView {
			maxFinalizedView = b.View
		}
	}

	// Persist and update in-memory state
	batch := new(leveldb.Batch)

	for _, b := range chain {
		s.finalizedChain = append(s.finalizedChain, b)
		blockHash := b.Hash()
		delete(s.notarisedBlocks, blockHash)

		// Store finalized height mapping
		heightKey := append([]byte{}, prefixFinalizedHeight...)
		heightKey = append(heightKey, uint64ToBytes(b.Height)...)
		batch.Put(heightKey, blockHash[:])
	}

	// Update latest height
	latestHeight := s.finalizedChain[len(s.finalizedChain)-1].Height
	batch.Put(keyLatestHeight, uint64ToBytes(latestHeight))

	if err := s.db.Write(batch, nil); err != nil {
		// Log error but continue - we have in-memory state
	}

	s.updateNotarisedTipAfterFinalization()
	s.pruneOldViews(maxFinalizedView)

	return chain
}

func (s *LevelDBStore) collectChain(target *types.Block, stopHash types.Hash) []*types.Block {
	var chain []*types.Block
	current := target

	for current != nil && current.Hash() != stopHash {
		chain = append([]*types.Block{current}, chain...)
		current = s.blocks[current.ParentHash]
	}

	if current == nil || current.Hash() != stopHash {
		return nil
	}

	return chain
}

func (s *LevelDBStore) updateNotarisedTipAfterFinalization() {
	finalizedTip := s.finalizedChain[len(s.finalizedChain)-1]

	if s.notarisedBlocks[s.notarisedTip.Hash()] == nil {
		s.notarisedTip = finalizedTip
	}

	for _, block := range s.notarisedBlocks {
		if block.Height > s.notarisedTip.Height && s.isValidChainToFinalized(block) {
			s.notarisedTip = block
		}
	}
}

func (s *LevelDBStore) pruneOldViews(finalizedView types.View) {
	for v := range s.votes {
		if v <= finalizedView {
			delete(s.votes, v)
		}
	}
	for v := range s.nullifies {
		if v <= finalizedView {
			delete(s.nullifies, v)
		}
	}
	for v := range s.proposals {
		if v <= finalizedView {
			delete(s.proposals, v)
		}
	}
	for v := range s.mNotarisations {
		if v <= finalizedView {
			delete(s.mNotarisations, v)
		}
	}
	for v := range s.nullificationCerts {
		if v <= finalizedView {
			delete(s.nullificationCerts, v)
		}
	}

	// Clear blocks from memory for finalized views (they're on disk)
	// Keep: genesis, notarisedBlocks, and blocks referenced by finalizedChain
	keep := make(map[types.Hash]bool)
	for _, b := range s.finalizedChain {
		keep[b.Hash()] = true
	}
	for h := range s.notarisedBlocks {
		keep[h] = true
	}
	for h, b := range s.blocks {
		if !keep[h] && b.View <= finalizedView {
			delete(s.blocks, h)
		}
	}

	// Clear cached L-notarisations (can reload from disk)
	for h := range s.lNotarisations {
		if !keep[h] {
			delete(s.lNotarisations, h)
		}
	}

	// Clear seenMessages (no longer needed for finalized views)
	s.seenMessages = make(map[string]bool)
}

// GetFinalizedChain returns the finalized chain.
func (s *LevelDBStore) GetFinalizedChain() []*types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*types.Block, len(s.finalizedChain))
	copy(result, s.finalizedChain)
	return result
}

// GetLatestFinalized returns the latest finalized block.
func (s *LevelDBStore) GetLatestFinalized() *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.finalizedChain) == 0 {
		return nil
	}
	return s.finalizedChain[len(s.finalizedChain)-1]
}

// GetNotarisedTip returns the notarised chain tip.
func (s *LevelDBStore) GetNotarisedTip() *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.notarisedTip
}

// CountConflictingEvidence counts evidence of no progress for a view.
func (s *LevelDBStore) CountConflictingEvidence(view types.View, notarisedBlockHash types.Hash) int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	seen := make(map[types.NodeID]bool)
	count := 0

	if s.nullifies[view] != nil {
		for nodeID := range s.nullifies[view] {
			if !seen[nodeID] {
				seen[nodeID] = true
				count++
			}
		}
	}

	if s.votes[view] != nil {
		for blockHash, votes := range s.votes[view] {
			if blockHash != notarisedBlockHash {
				for nodeID := range votes {
					if !seen[nodeID] {
						seen[nodeID] = true
						count++
					}
				}
			}
		}
	}

	return count
}

// GetNewNullifications returns new nullification certificates.
func (s *LevelDBStore) GetNewNullifications(lastSeen map[types.View]bool) []*types.Certificate {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*types.Certificate
	for view, cert := range s.nullificationCerts {
		if !lastSeen[view] {
			result = append(result, cert)
		}
	}
	return result
}

// GetNewMNotarisations returns new M-notarisation certificates.
func (s *LevelDBStore) GetNewMNotarisations(lastSeen map[types.View]bool) []*types.Certificate {
	s.mu.RLock()
	defer s.mu.RUnlock()

	var result []*types.Certificate
	for view, cert := range s.mNotarisations {
		if !lastSeen[view] {
			result = append(result, cert)
		}
	}
	return result
}

// MarkMessageSeen marks a message as seen.
func (s *LevelDBStore) MarkMessageSeen(msgID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.seenMessages[msgID] {
		return false
	}
	s.seenMessages[msgID] = true
	return true
}

// SelectParent selects the best parent block for a new proposal.
func (s *LevelDBStore) SelectParent(view types.View) *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.notarisedTip
}

// Helper functions for encoding/decoding

func gobEncode(v interface{}) ([]byte, error) {
	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func gobDecode(data []byte, v interface{}) error {
	buf := bytes.NewBuffer(data)
	dec := gob.NewDecoder(buf)
	return dec.Decode(v)
}

func uint64ToBytes(n uint64) []byte {
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, n)
	return b
}
