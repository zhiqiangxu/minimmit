// Package store provides message storage and quorum tracking for Minimmit.
package store

import (
	"fmt"
	"sync"

	"github.com/minimmit/minimmit/types"
)

// MemoryStore tracks all consensus messages and forms certificates.
// This is an in-memory implementation for testing purposes.
type MemoryStore struct {
	// Configuration (persisted)
	config *types.Configuration

	// Genesis block (persisted)
	genesis *types.Block

	// Blocks indexed by hash
	blocks map[types.Hash]*types.Block

	// Proposals indexed by view
	proposals map[types.View]*types.Block

	// Votes indexed by view -> blockHash -> nodeID -> message
	votes map[types.View]map[types.Hash]map[types.NodeID]*types.Message

	// Nullifies indexed by view -> nodeID -> message
	nullifies map[types.View]map[types.NodeID]*types.Message

	// M-notarisations indexed by view
	mNotarisations map[types.View]*types.Certificate

	// L-notarisations indexed by block hash
	lNotarisations map[types.Hash]*types.Certificate

	// Nullification certificates indexed by view
	nullificationCerts map[types.View]*types.Certificate

	// Finalized blocks in order
	finalizedChain []*types.Block

	// Notarised chain: M-notarised blocks extending from finalized tip
	// Maps block hash -> block for quick lookup
	notarisedBlocks map[types.Hash]*types.Block

	// Current tip of the notarised chain (highest height M-notarised block)
	notarisedTip *types.Block

	// Set of already-forwarded message hashes to avoid duplicates
	seenMessages map[string]bool

	mu sync.RWMutex
}

// NewMemoryStore creates a new in-memory store.
// The store starts empty - call InitGenesis to initialize with genesis config.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		blocks:             make(map[types.Hash]*types.Block),
		proposals:          make(map[types.View]*types.Block),
		votes:              make(map[types.View]map[types.Hash]map[types.NodeID]*types.Message),
		nullifies:          make(map[types.View]map[types.NodeID]*types.Message),
		mNotarisations:     make(map[types.View]*types.Certificate),
		lNotarisations:     make(map[types.Hash]*types.Certificate),
		nullificationCerts: make(map[types.View]*types.Certificate),
		finalizedChain:     make([]*types.Block, 0),
		notarisedBlocks:    make(map[types.Hash]*types.Block),
		seenMessages:       make(map[string]bool),
	}
}

// InitGenesis initializes the store with a genesis configuration.
// This should only be called once on first startup.
// Returns error if store is already initialized.
func (s *MemoryStore) InitGenesis(config *types.Configuration) error {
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

	return nil
}

// LoadConfiguration returns the current configuration.
// Returns nil if store is not initialized.
func (s *MemoryStore) LoadConfiguration() *types.Configuration {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.config
}

// IsInitialized returns true if the store has been initialized with genesis.
func (s *MemoryStore) IsInitialized() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.config != nil
}

// UpdateConfiguration updates the store's configuration (for epoch changes).
func (s *MemoryStore) UpdateConfiguration(config *types.Configuration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.config = config
}

// AddBlock adds a block to the store.
func (s *MemoryStore) AddBlock(block *types.Block) {
	s.mu.Lock()
	defer s.mu.Unlock()

	hash := block.Hash()
	s.blocks[hash] = block
	s.proposals[block.View] = block
}

// GetBlock returns a block by hash.
func (s *MemoryStore) GetBlock(hash types.Hash) *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.blocks[hash]
}

// GetProposal returns the proposal for a view.
func (s *MemoryStore) GetProposal(view types.View) *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.proposals[view]
}

// AddVote adds a vote message and returns any new certificates formed.
func (s *MemoryStore) AddVote(msg *types.Message) (mCert, lCert *types.Certificate) {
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

	// Don't add duplicate votes from same sender
	if _, exists := s.votes[view][blockHash][senderID]; exists {
		return nil, nil
	}

	s.votes[view][blockHash][senderID] = msg

	// Check if we can form certificates
	voteCount := len(s.votes[view][blockHash])

	// Check for M-notarisation (3f+1)
	if voteCount >= s.config.MThreshold() && s.mNotarisations[view] == nil {
		mCert = s.formCertificate(types.CertificateTypeMNotarisation, view, blockHash,
			s.votes[view][blockHash], s.config.MThreshold())
		s.mNotarisations[view] = mCert

		// Update notarised chain
		if block := s.blocks[blockHash]; block != nil {
			s.updateNotarisedChain(block)
		}
	}

	// Check for L-notarisation (4f+1)
	if voteCount >= s.config.LThreshold() && s.lNotarisations[blockHash] == nil {
		lCert = s.formCertificate(types.CertificateTypeLNotarisation, view, blockHash,
			s.votes[view][blockHash], s.config.LThreshold())
		s.lNotarisations[blockHash] = lCert
	}

	return mCert, lCert
}

// updateNotarisedChain updates the notarised chain when a block gets M-notarised.
// Must be called with lock held.
func (s *MemoryStore) updateNotarisedChain(block *types.Block) {
	hash := block.Hash()

	// Add to notarised blocks
	s.notarisedBlocks[hash] = block

	// Update tip if this block extends the current chain
	if s.notarisedTip == nil {
		s.notarisedTip = block
		return
	}

	// Check if this block extends from the current tip or is higher
	if block.ParentHash == s.notarisedTip.Hash() {
		// Direct extension
		s.notarisedTip = block
	} else if block.Height > s.notarisedTip.Height {
		// Higher block - verify it forms a valid chain back to finalized
		if s.isValidChainToFinalized(block) {
			s.notarisedTip = block
		}
	}
}

// isValidChainToFinalized checks if a block forms a valid chain back to the finalized tip.
// Must be called with lock held.
func (s *MemoryStore) isValidChainToFinalized(block *types.Block) bool {
	finalizedTip := s.finalizedChain[len(s.finalizedChain)-1]
	finalizedHash := finalizedTip.Hash()

	current := block
	for current != nil && current.Height > finalizedTip.Height {
		parent := s.blocks[current.ParentHash]
		if parent == nil {
			return false
		}
		// Parent must be either finalized or M-notarised
		if parent.Hash() != finalizedHash && s.notarisedBlocks[parent.Hash()] == nil {
			return false
		}
		current = parent
	}

	return current != nil && current.Hash() == finalizedHash
}

// AddNullify adds a nullify message and returns any new nullification certificate.
func (s *MemoryStore) AddNullify(msg *types.Message) *types.Certificate {
	s.mu.Lock()
	defer s.mu.Unlock()

	view := msg.View
	senderID := msg.SenderID

	// Initialize map if needed
	if s.nullifies[view] == nil {
		s.nullifies[view] = make(map[types.NodeID]*types.Message)
	}

	// Don't add duplicate nullifies from same sender
	if _, exists := s.nullifies[view][senderID]; exists {
		return nil
	}

	s.nullifies[view][senderID] = msg

	// Check if we can form nullification certificate (3f+1)
	nullifyCount := len(s.nullifies[view])
	if nullifyCount >= s.config.MThreshold() && s.nullificationCerts[view] == nil {
		cert := s.formCertificate(types.CertificateTypeNullification, view, types.EmptyHash,
			s.nullifies[view], s.config.MThreshold())
		s.nullificationCerts[view] = cert
		return cert
	}

	return nil
}

func (s *MemoryStore) formCertificate(certType types.CertificateType, view types.View, blockHash types.Hash,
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
func (s *MemoryStore) GetMNotarisation(view types.View) *types.Certificate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mNotarisations[view]
}

// GetLNotarisation returns the L-notarisation for a block.
func (s *MemoryStore) GetLNotarisation(blockHash types.Hash) *types.Certificate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.lNotarisations[blockHash]
}

// GetNullification returns the nullification certificate for a view.
func (s *MemoryStore) GetNullification(view types.View) *types.Certificate {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nullificationCerts[view]
}

// HasNullification checks if a nullification exists for a view.
func (s *MemoryStore) HasNullification(view types.View) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.nullificationCerts[view] != nil
}

// HasMNotarisation checks if an M-notarisation exists for a view.
func (s *MemoryStore) HasMNotarisation(view types.View) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.mNotarisations[view] != nil
}

// FinalizeBlock marks a block and all its ancestors as finalized.
// Returns all newly finalized blocks in order (oldest first).
func (s *MemoryStore) FinalizeBlock(block *types.Block) []*types.Block {
	s.mu.Lock()
	defer s.mu.Unlock()

	// Check if already finalized
	for _, b := range s.finalizedChain {
		if b.Hash() == block.Hash() {
			return nil
		}
	}

	// Collect all blocks from finalized tip to this block
	finalizedTip := s.finalizedChain[len(s.finalizedChain)-1]
	chain := s.collectChain(block, finalizedTip.Hash())

	if len(chain) == 0 {
		// Block doesn't connect to finalized chain
		return nil
	}

	// Find max finalized view for cleanup
	var maxFinalizedView types.View
	for _, b := range chain {
		if b.View > maxFinalizedView {
			maxFinalizedView = b.View
		}
	}

	// Finalize all blocks in order
	for _, b := range chain {
		s.finalizedChain = append(s.finalizedChain, b)
		// Remove from notarised blocks (now finalized)
		delete(s.notarisedBlocks, b.Hash())
	}

	// Update notarised tip if needed
	s.updateNotarisedTipAfterFinalization()

	// Prune old view data to prevent unbounded memory growth
	s.pruneOldViews(maxFinalizedView)

	return chain
}

// pruneOldViews removes data for views that have been finalized.
// Must be called with lock held.
func (s *MemoryStore) pruneOldViews(finalizedView types.View) {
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
}

// collectChain collects blocks from target back to (but not including) stopHash.
// Returns blocks in order from oldest to newest.
// Must be called with lock held.
func (s *MemoryStore) collectChain(target *types.Block, stopHash types.Hash) []*types.Block {
	var chain []*types.Block
	current := target

	for current != nil && current.Hash() != stopHash {
		chain = append([]*types.Block{current}, chain...)
		current = s.blocks[current.ParentHash]
	}

	if current == nil || current.Hash() != stopHash {
		// Didn't reach the stop point - invalid chain
		return nil
	}

	return chain
}

// updateNotarisedTipAfterFinalization updates the notarised tip after finalization.
// Must be called with lock held.
func (s *MemoryStore) updateNotarisedTipAfterFinalization() {
	finalizedTip := s.finalizedChain[len(s.finalizedChain)-1]

	// If notarised tip was finalized, reset to finalized tip
	if s.notarisedBlocks[s.notarisedTip.Hash()] == nil {
		s.notarisedTip = finalizedTip
	}

	// Find the highest notarised block that chains to finalized
	for _, block := range s.notarisedBlocks {
		if block.Height > s.notarisedTip.Height && s.isValidChainToFinalized(block) {
			s.notarisedTip = block
		}
	}
}

// GetFinalizedChain returns the finalized chain.
func (s *MemoryStore) GetFinalizedChain() []*types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := make([]*types.Block, len(s.finalizedChain))
	copy(result, s.finalizedChain)
	return result
}

// GetLatestFinalized returns the latest finalized block.
func (s *MemoryStore) GetLatestFinalized() *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.finalizedChain) == 0 {
		return nil
	}
	return s.finalizedChain[len(s.finalizedChain)-1]
}

// GetNotarisedTip returns the current tip of the notarised chain.
func (s *MemoryStore) GetNotarisedTip() *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.notarisedTip
}

// CountConflictingEvidence counts evidence of no progress for a view.
// Returns the count of (nullify, v) or (vote, b') where b' != notarisedBlock.
func (s *MemoryStore) CountConflictingEvidence(view types.View, notarisedBlockHash types.Hash) int {
	s.mu.RLock()
	defer s.mu.RUnlock()

	seen := make(map[types.NodeID]bool)
	count := 0

	// Count nullifies
	if s.nullifies[view] != nil {
		for nodeID := range s.nullifies[view] {
			if !seen[nodeID] {
				seen[nodeID] = true
				count++
			}
		}
	}

	// Count votes for different blocks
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

// GetNewNullifications returns nullification certificates that haven't been seen.
func (s *MemoryStore) GetNewNullifications(lastSeen map[types.View]bool) []*types.Certificate {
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

// GetNewMNotarisations returns M-notarisation certificates that haven't been seen.
func (s *MemoryStore) GetNewMNotarisations(lastSeen map[types.View]bool) []*types.Certificate {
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

// MarkMessageSeen marks a message as seen to avoid re-forwarding.
func (s *MemoryStore) MarkMessageSeen(msgID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.seenMessages[msgID] {
		return false
	}
	s.seenMessages[msgID] = true
	return true
}

// SelectParent selects the best parent block for a new proposal.
// Returns the tip of the notarised chain (highest M-notarised block).
// This enables pipelined proposals.
func (s *MemoryStore) SelectParent(view types.View) *types.Block {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.notarisedTip
}

// GetNotarisedChainLength returns the number of M-notarised blocks not yet finalized.
func (s *MemoryStore) GetNotarisedChainLength() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.notarisedBlocks)
}
