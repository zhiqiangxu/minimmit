package types

// Store defines the interface for consensus state storage.
// Implementations handle message tracking, certificate formation, and chain state.
type Store interface {
	// Genesis and configuration
	InitGenesis(config *Configuration) error
	LoadConfiguration() *Configuration
	IsInitialized() bool
	UpdateConfiguration(config *Configuration)

	// Block storage
	AddBlock(block *Block)
	GetBlock(hash Hash) *Block
	GetProposal(view View) *Block
	SelectParent(view View) *Block

	// Vote handling - returns any certificates formed
	AddVote(msg *Message) (mCert, lCert *Certificate)
	AddNullify(msg *Message) *Certificate

	// Certificate queries
	GetMNotarisation(view View) *Certificate
	GetLNotarisation(blockHash Hash) *Certificate
	GetNullification(view View) *Certificate
	HasMNotarisation(view View) bool
	HasNullification(view View) bool

	// Certificate forwarding helpers
	GetNewNullifications(lastSeen map[View]bool) []*Certificate
	GetNewMNotarisations(lastSeen map[View]bool) []*Certificate

	// Finalization
	FinalizeBlock(block *Block) []*Block
	GetFinalizedChain() []*Block
	GetLatestFinalized() *Block
	GetNotarisedTip() *Block

	// Conflict detection
	CountConflictingEvidence(view View, blockHash Hash) int

	// Message deduplication
	MarkMessageSeen(msgID string) bool
}
