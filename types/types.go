// Package types defines the core data structures for the Minimmit consensus protocol.
package types

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
)

// NodeID uniquely identifies a node in the network.
type NodeID uint64

// View represents a consensus view/round number (monotonically increasing).
type View uint64

// Epoch represents a configuration epoch (increments on reconfiguration).
type Epoch uint64

// Hash represents a 32-byte hash.
type Hash [32]byte

// EmptyHash is the zero hash.
var EmptyHash = Hash{}

// Signature represents a cryptographic signature.
type Signature []byte

// Block represents a block in the chain.
type Block struct {
	// Height is the block's position in the chain (sequential: 0, 1, 2, ...).
	Height uint64

	// View is the view number in which this block was proposed.
	View View

	// Epoch is the configuration epoch when this block was created.
	Epoch Epoch

	// ParentHash is the hash of the parent block.
	ParentHash Hash

	// ProposerID is the ID of the node that proposed this block.
	ProposerID NodeID

	// Payload contains the actual data (transactions, etc.).
	Payload []byte

	// Signature is the proposer's signature over the block.
	Signature Signature
}

// Hash computes the hash of the block (excluding signature).
func (b *Block) Hash() Hash {
	h := sha256.New()
	binary.Write(h, binary.BigEndian, b.Height)
	binary.Write(h, binary.BigEndian, b.View)
	binary.Write(h, binary.BigEndian, b.Epoch)
	h.Write(b.ParentHash[:])
	binary.Write(h, binary.BigEndian, b.ProposerID)
	h.Write(b.Payload)
	var hash Hash
	copy(hash[:], h.Sum(nil))
	return hash
}

// String returns a string representation of the block.
func (b *Block) String() string {
	return fmt.Sprintf("Block{height=%d, view=%d, epoch=%d, proposer=%d}",
		b.Height, b.View, b.Epoch, b.ProposerID)
}

// MessageType identifies the type of consensus message.
type MessageType uint8

const (
	// MessageTypeProposal is a block proposal from the leader.
	MessageTypeProposal MessageType = iota

	// MessageTypeVote is a vote for a proposed block.
	MessageTypeVote

	// MessageTypeNullify is a nullification message for view change.
	MessageTypeNullify

	// MessageTypeCertificate is a batch certificate (M-notarisation or nullification).
	MessageTypeCertificate
)

func (mt MessageType) String() string {
	switch mt {
	case MessageTypeProposal:
		return "Proposal"
	case MessageTypeVote:
		return "Vote"
	case MessageTypeNullify:
		return "Nullify"
	case MessageTypeCertificate:
		return "Certificate"
	default:
		return "Unknown"
	}
}

// Message represents a consensus message.
type Message struct {
	// Type is the message type.
	Type MessageType

	// Epoch is the configuration epoch this message pertains to.
	Epoch Epoch

	// View is the view number this message pertains to.
	View View

	// Block is the block being proposed or voted on (nil for nullify).
	Block *Block

	// BlockHash is the hash of the block (for votes).
	BlockHash Hash

	// SenderID is the ID of the node that sent this message.
	SenderID NodeID

	// Signature is the sender's signature over the message.
	Signature Signature

	// Certificate is a batch certificate (for MessageTypeCertificate).
	Certificate *Certificate
}

// SigningBytes returns the bytes to be signed for this message.
func (m *Message) SigningBytes() []byte {
	buf := new(bytes.Buffer)
	buf.WriteByte(byte(m.Type))
	binary.Write(buf, binary.BigEndian, m.Epoch)
	binary.Write(buf, binary.BigEndian, m.View)
	buf.Write(m.BlockHash[:])
	binary.Write(buf, binary.BigEndian, m.SenderID)
	return buf.Bytes()
}

// String returns a string representation of the message.
func (m *Message) String() string {
	switch m.Type {
	case MessageTypeProposal:
		return fmt.Sprintf("Proposal{view=%d, block=%s, from=%d}", m.View, m.Block, m.SenderID)
	case MessageTypeVote:
		return fmt.Sprintf("Vote{view=%d, block=%x..., from=%d}", m.View, m.BlockHash[:4], m.SenderID)
	case MessageTypeNullify:
		return fmt.Sprintf("Nullify{view=%d, from=%d}", m.View, m.SenderID)
	case MessageTypeCertificate:
		if m.Certificate != nil {
			return fmt.Sprintf("Certificate{type=%s, view=%d, from=%d}", m.Certificate.Type, m.Certificate.View, m.SenderID)
		}
		return fmt.Sprintf("Certificate{view=%d, from=%d}", m.View, m.SenderID)
	default:
		return fmt.Sprintf("Message{type=%d, view=%d, from=%d}", m.Type, m.View, m.SenderID)
	}
}

// Certificate represents a collection of signatures forming a quorum.
type Certificate struct {
	// Type indicates what this certificate is for.
	Type CertificateType

	// View is the view number.
	View View

	// BlockHash is the hash of the certified block (if applicable).
	BlockHash Hash

	// Signers are the node IDs that contributed signatures.
	Signers []NodeID

	// Signatures are the corresponding signatures.
	Signatures []Signature
}

// CertificateType identifies the type of certificate.
type CertificateType uint8

const (
	// CertificateTypeMNotarisation is an M-notarisation (3f+1 votes).
	CertificateTypeMNotarisation CertificateType = iota

	// CertificateTypeLNotarisation is an L-notarisation (4f+1 votes).
	CertificateTypeLNotarisation

	// CertificateTypeNullification is a nullification certificate.
	CertificateTypeNullification
)

func (ct CertificateType) String() string {
	switch ct {
	case CertificateTypeMNotarisation:
		return "M-Notarisation"
	case CertificateTypeLNotarisation:
		return "L-Notarisation"
	case CertificateTypeNullification:
		return "Nullification"
	default:
		return "Unknown"
	}
}

// Config holds the protocol configuration.
type Config struct {
	// N is the total number of nodes (must be >= 5f+1).
	N int

	// F is the maximum number of Byzantine faulty nodes.
	F int

	// DeltaMs is the network delay bound in milliseconds.
	DeltaMs int

	// NodeID is this node's identifier.
	NodeID NodeID
}

// MThreshold returns the M-notarisation threshold (3f+1).
func (c *Config) MThreshold() int {
	return 3*c.F + 1
}

// LThreshold returns the L-notarisation threshold (4f+1).
func (c *Config) LThreshold() int {
	return 4*c.F + 1
}

// ConflictThreshold returns the threshold for conflict detection (2f+1).
func (c *Config) ConflictThreshold() int {
	return 2*c.F + 1
}

// Validate checks if the configuration is valid.
func (c *Config) Validate() error {
	if c.N < 5*c.F+1 {
		return fmt.Errorf("invalid config: n=%d must be >= 5f+1=%d", c.N, 5*c.F+1)
	}
	if c.F < 0 {
		return fmt.Errorf("invalid config: f=%d must be >= 0", c.F)
	}
	if c.DeltaMs <= 0 {
		return fmt.Errorf("invalid config: deltaMs=%d must be > 0", c.DeltaMs)
	}
	return nil
}

// GenesisBlock creates the genesis block.
func GenesisBlock() *Block {
	return &Block{
		Height:     0,
		View:       0,
		Epoch:      0,
		ParentHash: EmptyHash,
		ProposerID: 0,
		Payload:    []byte("genesis"),
	}
}

// Configuration represents the validator set for an epoch.
type Configuration struct {
	// Epoch is the configuration version.
	Epoch Epoch

	// Members are the active validator node IDs.
	Members []NodeID

	// PublicKeys maps node IDs to their public keys.
	PublicKeys map[NodeID][]byte

	// N is the total number of validators.
	N int

	// F is the maximum number of Byzantine faulty nodes.
	F int
}

// NewConfiguration creates a new configuration.
func NewConfiguration(epoch Epoch, members []NodeID, publicKeys map[NodeID][]byte) *Configuration {
	n := len(members)
	f := (n - 1) / 5 // max f where n >= 5f+1
	return &Configuration{
		Epoch:      epoch,
		Members:    members,
		PublicKeys: publicKeys,
		N:          n,
		F:          f,
	}
}

// MThreshold returns the M-notarisation threshold (3f+1).
func (c *Configuration) MThreshold() int {
	return 3*c.F + 1
}

// LThreshold returns the L-notarisation threshold (4f+1).
func (c *Configuration) LThreshold() int {
	return 4*c.F + 1
}

// ConflictThreshold returns the threshold for conflict detection (2f+1).
func (c *Configuration) ConflictThreshold() int {
	return 2*c.F + 1
}

// IsMember checks if a node is a member of this configuration.
func (c *Configuration) IsMember(nodeID NodeID) bool {
	for _, m := range c.Members {
		if m == nodeID {
			return true
		}
	}
	return false
}

// ValidatorSelector determines how the validator set changes and leader selection.
type ValidatorSelector interface {
	// GetLeader returns the leader for a given view.
	GetLeader(view View, config *Configuration) NodeID

	// ProcessBlock processes a finalized block and returns a new
	// Configuration if an epoch change should occur, nil otherwise.
	ProcessBlock(block *Block, current *Configuration) *Configuration
}

// =============================================================================
// Crypto Interfaces
// =============================================================================

// Signer handles signing operations for a node.
type Signer interface {
	// SignBlock signs a block and sets its Signature field.
	SignBlock(block *Block)

	// SignMessage signs a message and sets its Signature field.
	SignMessage(msg *Message)
}

// Verifier handles signature verification.
type Verifier interface {
	// VerifyBlock verifies a block's signature.
	VerifyBlock(block *Block) bool

	// VerifyMessage verifies a message's signature.
	VerifyMessage(msg *Message) bool

	// VerifyCertificate verifies all signatures in a certificate.
	VerifyCertificate(cert *Certificate) bool
}

// VerifierFactory creates a Verifier from public keys.
// This allows different crypto implementations to be plugged in.
type VerifierFactory interface {
	// NewVerifier creates a Verifier from public key bytes.
	NewVerifier(publicKeys map[NodeID][]byte) Verifier
}

// KeyPair represents a cryptographic key pair.
type KeyPair interface {
	// PublicKeyBytes returns the public key as bytes.
	PublicKeyBytes() []byte

	// Sign signs the given data.
	Sign(data []byte) Signature

	// Verify verifies a signature against the public key.
	Verify(data []byte, sig Signature) bool
}

// KeyRegistry manages key pairs for nodes.
type KeyRegistry interface {
	// GenerateKeys generates key pairs for n nodes (IDs 0 to n-1).
	GenerateKeys(n int) error

	// GetKeyPair returns the key pair for a node.
	GetKeyPair(nodeID NodeID) KeyPair

	// GetPublicKeys returns all public keys as bytes.
	GetPublicKeys() map[NodeID][]byte
}

// SignerFactory creates a Signer for a node.
type SignerFactory interface {
	// NewSigner creates a Signer for the given node with the given key pair.
	NewSigner(nodeID NodeID, keyPair KeyPair) Signer
}
