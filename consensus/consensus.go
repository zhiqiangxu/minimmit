// Package consensus implements the Minimmit consensus algorithm.
package consensus

import (
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/minimmit/minimmit/types"
)

// Engine implements the Minimmit consensus algorithm (Algorithm 1).
type Engine struct {
	nodeID   types.NodeID
	deltaMs  int // network delay bound in milliseconds
	signer   types.Signer
	verifier types.Verifier
	store    types.Store
	network  types.Transport

	// Factory for creating new verifiers on epoch change
	verifierFactory types.VerifierFactory

	// Current configuration (validator set)
	configuration *types.Configuration
	selector      types.ValidatorSelector

	// Current state (per Algorithm 1)
	view      types.View  // v: current view
	proposed  bool        // proposed: has proposed in this view
	notarised *types.Hash // notarised: block we voted for (nil = ⊥)
	nullified bool        // nullified: have we sent nullify for this view

	// Timer for view timeout
	viewTimer   *time.Timer
	viewStarted time.Time

	// Channels for coordination
	stopCh  chan struct{}
	eventCh chan event

	// Callbacks
	onFinalize func(*types.Block)

	mu      sync.RWMutex
	running bool

	// Track forwarded certificates to avoid duplicates
	forwardedNullifications map[types.View]bool
	forwardedMNotarisations map[types.View]bool
}

type event struct {
	eventType eventType
	msg       *types.Message
}

type eventType int

const (
	eventMessage eventType = iota
	eventTimeout
	eventTick
)

// NewEngine creates a new consensus engine.
// selector must not be nil.
func NewEngine(
	nodeID types.NodeID,
	deltaMs int,
	signer types.Signer,
	verifier types.Verifier,
	verifierFactory types.VerifierFactory,
	store types.Store,
	network types.Transport,
	initialConfig *types.Configuration,
	selector types.ValidatorSelector,
) *Engine {
	if selector == nil {
		panic("selector must not be nil")
	}
	return &Engine{
		nodeID:                  nodeID,
		deltaMs:                 deltaMs,
		signer:                  signer,
		verifier:                verifier,
		verifierFactory:         verifierFactory,
		store:                   store,
		network:                 network,
		configuration:           initialConfig,
		selector:                selector,
		view:                    1, // Start at view 1 (genesis is view 0)
		stopCh:                  make(chan struct{}),
		eventCh:                 make(chan event, 1000),
		forwardedNullifications: make(map[types.View]bool),
		forwardedMNotarisations: make(map[types.View]bool),
	}
}

// SetFinalizeCallback sets the callback for when a block is finalized.
func (e *Engine) SetFinalizeCallback(cb func(*types.Block)) {
	e.onFinalize = cb
}

// Start starts the consensus engine.
func (e *Engine) Start() error {
	e.mu.Lock()
	if e.running {
		e.mu.Unlock()
		return fmt.Errorf("engine already running")
	}
	e.running = true
	e.mu.Unlock()

	// Start receiving messages
	go e.receiveLoop()

	// Start main event loop
	go e.eventLoop()

	// Start ticker for periodic tasks (line 1-3 of Algorithm 1)
	ticker := time.NewTicker(time.Duration(e.deltaMs) * time.Millisecond / 10)
	go e.tickerLoop(ticker)

	// Initialize view timer
	e.resetViewTimer()

	log.Printf("[Node %d] Consensus engine started at epoch %d, view %d",
		e.nodeID, e.configuration.Epoch, e.view)
	return nil
}

// Stop stops the consensus engine.
func (e *Engine) Stop() {
	e.mu.Lock()
	if !e.running {
		e.mu.Unlock()
		return
	}
	e.running = false
	e.mu.Unlock()

	close(e.stopCh)
	if e.viewTimer != nil {
		e.viewTimer.Stop()
	}
}

func (e *Engine) receiveLoop() {
	msgCh := e.network.Receive()
	for {
		select {
		case <-e.stopCh:
			return
		case msg, ok := <-msgCh:
			if !ok {
				return
			}
			select {
			case e.eventCh <- event{eventType: eventMessage, msg: msg}:
			case <-e.stopCh:
				return
			}
		}
	}
}

func (e *Engine) tickerLoop(ticker *time.Ticker) {
	defer ticker.Stop()
	for {
		select {
		case <-e.stopCh:
			return
		case <-ticker.C:
			select {
			case e.eventCh <- event{eventType: eventTick}:
			case <-e.stopCh:
				return
			}
		}
	}
}

func (e *Engine) eventLoop() {
	for {
		select {
		case <-e.stopCh:
			return
		case evt := <-e.eventCh:
			e.handleEvent(evt)
		}
	}
}

func (e *Engine) handleEvent(evt event) {
	e.mu.Lock()
	defer e.mu.Unlock()

	switch evt.eventType {
	case eventMessage:
		e.handleMessage(evt.msg)
	case eventTimeout:
		e.handleTimeout()
	case eventTick:
		e.handleTick()
	}
}

// handleTick implements lines 1-3 of Algorithm 1:
// At every timeslot t:
//   - Send new nullifications in S to all processors
//   - Send new M-notarisations in S to all processors
func (e *Engine) handleTick() {
	// Forward new nullifications as batch certificates
	newNullifs := e.store.GetNewNullifications(e.forwardedNullifications)
	for _, cert := range newNullifs {
		e.forwardedNullifications[cert.View] = true
		msg := &types.Message{
			Type:        types.MessageTypeCertificate,
			Epoch:       e.configuration.Epoch,
			SenderID:    e.nodeID,
			Certificate: cert,
		}
		e.signer.SignMessage(msg)
		e.network.Broadcast(msg)
	}

	// Forward new M-notarisations as batch certificates
	newMNots := e.store.GetNewMNotarisations(e.forwardedMNotarisations)
	for _, cert := range newMNots {
		e.forwardedMNotarisations[cert.View] = true
		msg := &types.Message{
			Type:        types.MessageTypeCertificate,
			Epoch:       e.configuration.Epoch,
			SenderID:    e.nodeID,
			Certificate: cert,
		}
		e.signer.SignMessage(msg)
		e.network.Broadcast(msg)
	}

	// Lines 5-7: If we're the leader and haven't proposed, propose now
	if e.isLeader(e.view) && !e.proposed {
		e.propose()
	}
}

func (e *Engine) handleMessage(msg *types.Message) {
	// Check epoch - reject messages from different epochs
	if msg.Epoch != e.configuration.Epoch {
		// Could be from future epoch (node is behind) or past epoch (stale)
		return
	}

	// Check if sender is a valid member
	if !e.configuration.IsMember(msg.SenderID) {
		log.Printf("[Node %d] Message from non-member %d", e.nodeID, msg.SenderID)
		return
	}

	// Verify signature
	if !e.verifier.VerifyMessage(msg) {
		log.Printf("[Node %d] Invalid signature on message from %d", e.nodeID, msg.SenderID)
		return
	}

	switch msg.Type {
	case types.MessageTypeProposal:
		e.handleProposal(msg)
	case types.MessageTypeVote:
		e.handleVote(msg)
	case types.MessageTypeNullify:
		e.handleNullify(msg)
	case types.MessageTypeCertificate:
		e.handleCertificate(msg)
	}
}

// handleProposal implements lines 9-11 of Algorithm 1:
// If S contains a valid proposal b for view v:
//   If notarised = ⊥ and nullified = false:
//     Set notarised := b and send (vote, b) to all processors
func (e *Engine) handleProposal(msg *types.Message) {
	block := msg.Block
	if block == nil {
		return
	}

	// Only process proposals for current view
	if block.View != e.view {
		// Store for potential future use
		if block.View > e.view {
			e.store.AddBlock(block)
		}
		return
	}

	// Verify the proposer is the leader for this view
	expectedLeader := e.selector.GetLeader(block.View, e.configuration)
	if block.ProposerID != expectedLeader {
		log.Printf("[Node %d] Invalid proposer for view %d: got %d, expected %d",
			e.nodeID, block.View, block.ProposerID, expectedLeader)
		return
	}

	// Verify block signature
	if !e.verifier.VerifyBlock(block) {
		log.Printf("[Node %d] Invalid block signature", e.nodeID)
		return
	}

	// Store the block
	e.store.AddBlock(block)

	// Proposal counts as implicit vote from proposer
	e.store.AddVote(msg)

	// Lines 9-11: Vote if we haven't voted yet and haven't nullified
	if e.notarised == nil && !e.nullified {
		blockHash := block.Hash()
		e.notarised = &blockHash

		// Send vote
		voteMsg := &types.Message{
			Type:      types.MessageTypeVote,
			Epoch:     e.configuration.Epoch,
			View:      e.view,
			BlockHash: blockHash,
			SenderID:  e.nodeID,
		}
		e.signer.SignMessage(voteMsg)

		// Add our own vote to store
		e.store.AddVote(voteMsg)

		// Broadcast vote
		e.network.Broadcast(voteMsg)

		log.Printf("[Node %d] Voted for block in view %d", e.nodeID, e.view)
	}
}

// handleVote implements vote collection and certificate formation.
func (e *Engine) handleVote(msg *types.Message) {
	// Add vote to store
	mCert, lCert := e.store.AddVote(msg)

	// Lines 31-32: If S contains a new L-notarisation for any block b: Finalise b
	if lCert != nil {
		block := e.store.GetBlock(lCert.BlockHash)
		if block != nil {
			e.finalizeBlock(block)
		}
	}

	// Lines 19-21: If S contains an M-notarisation for some b with b.view = v
	if mCert != nil && mCert.View == e.view {
		// Lines 19-20: If notarised = ⊥ and nullified = false, send vote
		if e.notarised == nil && !e.nullified {
			block := e.store.GetBlock(mCert.BlockHash)
			if block != nil {
				blockHash := block.Hash()
				e.notarised = &blockHash

				voteMsg := &types.Message{
					Type:      types.MessageTypeVote,
					Epoch:     e.configuration.Epoch,
					View:      e.view,
					BlockHash: blockHash,
					SenderID:  e.nodeID,
				}
				e.signer.SignMessage(voteMsg)
				e.store.AddVote(voteMsg)
				e.network.Broadcast(voteMsg)

				log.Printf("[Node %d] Late vote for M-notarised block in view %d", e.nodeID, e.view)
			}
		}

		// Line 21: Advance to next view
		e.advanceView()
	}

	// Lines 24-29: Check for conflicting evidence
	e.checkConflictingEvidence()
}

// handleNullify implements lines 16-17 of Algorithm 1:
// If S contains a nullification for v:
//   Set v := v + 1, nullified := false, proposed := false, notarised := ⊥, T := 0
func (e *Engine) handleNullify(msg *types.Message) {
	// Add nullify to store
	e.store.AddNullify(msg)

	// If we have a nullification certificate for current view, advance
	if e.store.HasNullification(e.view) {
		log.Printf("[Node %d] Nullification for view %d", e.nodeID, e.view)
		e.advanceView()
	}

	// Lines 24-29: Check for conflicting evidence
	e.checkConflictingEvidence()
}

// handleCertificate processes a batch certificate message.
func (e *Engine) handleCertificate(msg *types.Message) {
	cert := msg.Certificate
	if cert == nil {
		return
	}

	// Verify all signatures in the certificate
	if !e.verifyCertificate(cert) {
		log.Printf("[Node %d] Invalid certificate signatures", e.nodeID)
		return
	}

	switch cert.Type {
	case types.CertificateTypeMNotarisation:
		e.processMNotarisationCert(cert)
	case types.CertificateTypeLNotarisation:
		e.processLNotarisationCert(cert)
	case types.CertificateTypeNullification:
		e.processNullificationCert(cert)
	}
}

// verifyCertificate verifies all signatures in a certificate.
func (e *Engine) verifyCertificate(cert *types.Certificate) bool {
	if len(cert.Signers) != len(cert.Signatures) {
		return false
	}

	for i, signerID := range cert.Signers {
		// Reconstruct the message that was signed
		var msgType types.MessageType
		switch cert.Type {
		case types.CertificateTypeMNotarisation, types.CertificateTypeLNotarisation:
			msgType = types.MessageTypeVote
		case types.CertificateTypeNullification:
			msgType = types.MessageTypeNullify
		}

		msg := &types.Message{
			Type:      msgType,
			Epoch:     e.configuration.Epoch,
			View:      cert.View,
			BlockHash: cert.BlockHash,
			SenderID:  signerID,
			Signature: cert.Signatures[i],
		}

		if !e.verifier.VerifyMessage(msg) {
			return false
		}
	}
	return true
}

// processMNotarisationCert processes an M-notarisation certificate.
func (e *Engine) processMNotarisationCert(cert *types.Certificate) {
	// Add each vote to store (this may form L-cert)
	var lCert *types.Certificate
	for i, signerID := range cert.Signers {
		msg := &types.Message{
			Type:      types.MessageTypeVote,
			Epoch:     e.configuration.Epoch,
			View:      cert.View,
			BlockHash: cert.BlockHash,
			SenderID:  signerID,
			Signature: cert.Signatures[i],
		}
		_, newLCert := e.store.AddVote(msg)
		if newLCert != nil {
			lCert = newLCert
		}
	}

	// If L-notarisation formed, finalize block
	if lCert != nil {
		block := e.store.GetBlock(lCert.BlockHash)
		if block != nil {
			e.finalizeBlock(block)
		}
	}

	// If M-notarisation for current view, handle late vote and advance
	if cert.View == e.view {
		if e.notarised == nil && !e.nullified {
			block := e.store.GetBlock(cert.BlockHash)
			if block != nil {
				blockHash := block.Hash()
				e.notarised = &blockHash

				voteMsg := &types.Message{
					Type:      types.MessageTypeVote,
					Epoch:     e.configuration.Epoch,
					View:      e.view,
					BlockHash: blockHash,
					SenderID:  e.nodeID,
				}
				e.signer.SignMessage(voteMsg)
				e.store.AddVote(voteMsg)
				e.network.Broadcast(voteMsg)

				log.Printf("[Node %d] Late vote for M-notarised block in view %d", e.nodeID, e.view)
			}
		}
		e.advanceView()
	}

	e.checkConflictingEvidence()
}

// processLNotarisationCert processes an L-notarisation certificate.
func (e *Engine) processLNotarisationCert(cert *types.Certificate) {
	// Add votes to store
	for i, signerID := range cert.Signers {
		msg := &types.Message{
			Type:      types.MessageTypeVote,
			Epoch:     e.configuration.Epoch,
			View:      cert.View,
			BlockHash: cert.BlockHash,
			SenderID:  signerID,
			Signature: cert.Signatures[i],
		}
		e.store.AddVote(msg)
	}

	// Finalize the block
	block := e.store.GetBlock(cert.BlockHash)
	if block != nil {
		e.finalizeBlock(block)
	}
}

// processNullificationCert processes a nullification certificate.
func (e *Engine) processNullificationCert(cert *types.Certificate) {
	// Add each nullify to store
	for i, signerID := range cert.Signers {
		msg := &types.Message{
			Type:      types.MessageTypeNullify,
			Epoch:     e.configuration.Epoch,
			View:      cert.View,
			SenderID:  signerID,
			Signature: cert.Signatures[i],
		}
		e.store.AddNullify(msg)
	}

	// If nullification for current view, advance
	if e.store.HasNullification(e.view) {
		log.Printf("[Node %d] Nullification for view %d (from cert)", e.nodeID, e.view)
		e.advanceView()
	}

	e.checkConflictingEvidence()
}

// handleTimeout implements lines 13-14 of Algorithm 1:
// If T = 2Δ, nullified = false and notarised = ⊥:
//   Set nullified := true and send (nullify, v) to all processors
func (e *Engine) handleTimeout() {
	if !e.nullified && e.notarised == nil {
		e.sendNullify()
	}
}

// checkConflictingEvidence implements lines 24-29 of Algorithm 1:
// If nullified = false, notarised ≠ ⊥ and S contains ≥ 2f+1 messages showing conflict:
//   Set nullified := true and send (nullify, v) to all processors
func (e *Engine) checkConflictingEvidence() {
	if e.nullified || e.notarised == nil {
		return
	}

	conflictCount := e.store.CountConflictingEvidence(e.view, *e.notarised)
	if conflictCount >= e.configuration.ConflictThreshold() {
		log.Printf("[Node %d] Detected %d conflicting messages, sending nullify",
			e.nodeID, conflictCount)
		e.sendNullify()
	}
}

func (e *Engine) sendNullify() {
	e.nullified = true

	nullifyMsg := &types.Message{
		Type:     types.MessageTypeNullify,
		Epoch:    e.configuration.Epoch,
		View:     e.view,
		SenderID: e.nodeID,
	}
	e.signer.SignMessage(nullifyMsg)

	// Add our own nullify to store
	nullifCert := e.store.AddNullify(nullifyMsg)

	// Broadcast nullify
	e.network.Broadcast(nullifyMsg)

	log.Printf("[Node %d] Sent nullify for view %d", e.nodeID, e.view)

	// If our nullify completed the certificate, advance view
	if nullifCert != nil && nullifCert.View == e.view {
		e.advanceView()
	}
}

// propose implements lines 5-7 of Algorithm 1:
// If p_i = lead(v) and proposed = false:
//   ProposeChild(SelectParent(S, v), v)
//   Set proposed := true
func (e *Engine) propose() {
	parent := e.store.SelectParent(e.view)
	if parent == nil {
		log.Printf("[Node %d] No parent block found for view %d", e.nodeID, e.view)
		return
	}

	block := &types.Block{
		Height:     parent.Height + 1,
		View:       e.view,
		Epoch:      e.configuration.Epoch,
		ParentHash: parent.Hash(),
		ProposerID: e.nodeID,
		Payload:    []byte(fmt.Sprintf("block-%d", e.view)), // Placeholder payload
	}
	e.signer.SignBlock(block)
	e.store.AddBlock(block)

	e.proposed = true

	// Create proposal message
	proposalMsg := &types.Message{
		Type:      types.MessageTypeProposal,
		Epoch:     e.configuration.Epoch,
		View:      e.view,
		Block:     block,
		BlockHash: block.Hash(),
		SenderID:  e.nodeID,
	}
	e.signer.SignMessage(proposalMsg)

	// Broadcast proposal
	e.network.Broadcast(proposalMsg)

	log.Printf("[Node %d] Proposed block for view %d (height %d)", e.nodeID, e.view, block.Height)

	// Proposal counts as implicit vote - add to local store (no separate broadcast)
	blockHash := block.Hash()
	e.notarised = &blockHash
	e.store.AddVote(proposalMsg)
}

// advanceView implements view advancement (lines 17, 21):
// Set v := v + 1, nullified := false, proposed := false, notarised := ⊥, T := 0
func (e *Engine) advanceView() {
	e.view++
	e.nullified = false
	e.proposed = false
	e.notarised = nil
	e.resetViewTimer()

	log.Printf("[Node %d] Advanced to view %d", e.nodeID, e.view)
}

func (e *Engine) resetViewTimer() {
	if e.viewTimer != nil {
		e.viewTimer.Stop()
	}

	// Timer for 2Δ
	timeout := time.Duration(2*e.deltaMs) * time.Millisecond
	e.viewTimer = time.AfterFunc(timeout, func() {
		select {
		case e.eventCh <- event{eventType: eventTimeout}:
		case <-e.stopCh:
		}
	})
	e.viewStarted = time.Now()
}

func (e *Engine) finalizeBlock(block *types.Block) {
	// FinalizeBlock returns all newly finalized blocks (including ancestors)
	finalizedBlocks := e.store.FinalizeBlock(block)
	if len(finalizedBlocks) == 0 {
		return // Already finalized or invalid chain
	}

	// Find highest finalized view for cleanup
	var maxFinalizedView types.View
	for _, b := range finalizedBlocks {
		if b.View > maxFinalizedView {
			maxFinalizedView = b.View
		}
	}

	// Prune forwarded tracking maps for finalized views
	e.pruneForwardedMaps(maxFinalizedView)

	// Process each finalized block in order
	for _, b := range finalizedBlocks {
		log.Printf("[Node %d] Finalized block at height %d, view %d", e.nodeID, b.Height, b.View)

		if e.onFinalize != nil {
			e.onFinalize(b)
		}

		// Check if selector wants to change epoch
		if newConfig := e.selector.ProcessBlock(b, e.configuration); newConfig != nil {
			e.transitionToNewEpoch(newConfig)
		}
	}
}

// pruneForwardedMaps removes entries for views that have been finalized.
func (e *Engine) pruneForwardedMaps(finalizedView types.View) {
	for v := range e.forwardedNullifications {
		if v <= finalizedView {
			delete(e.forwardedNullifications, v)
		}
	}
	for v := range e.forwardedMNotarisations {
		if v <= finalizedView {
			delete(e.forwardedMNotarisations, v)
		}
	}
}

// transitionToNewEpoch handles epoch change.
func (e *Engine) transitionToNewEpoch(newConfig *types.Configuration) {
	oldEpoch := e.configuration.Epoch
	e.configuration = newConfig

	log.Printf("[Node %d] Epoch change: %d -> %d (n=%d, f=%d)",
		e.nodeID, oldEpoch, newConfig.Epoch, newConfig.N, newConfig.F)

	// Update verifier with new public keys using factory
	if e.verifierFactory != nil {
		e.verifier = e.verifierFactory.NewVerifier(newConfig.PublicKeys)
	}
}

// isLeader checks if this node is the leader for the given view.
func (e *Engine) isLeader(view types.View) bool {
	return e.selector.GetLeader(view, e.configuration) == e.nodeID
}

// GetView returns the current view.
func (e *Engine) GetView() types.View {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.view
}

// GetEpoch returns the current epoch.
func (e *Engine) GetEpoch() types.Epoch {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.configuration.Epoch
}

// GetConfiguration returns the current configuration.
func (e *Engine) GetConfiguration() *types.Configuration {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.configuration
}

// GetState returns the current consensus state.
func (e *Engine) GetState() (view types.View, proposed, nullified bool, notarised *types.Hash) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.view, e.proposed, e.nullified, e.notarised
}
