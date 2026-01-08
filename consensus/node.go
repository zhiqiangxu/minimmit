// Package consensus provides a high-level interface for running Minimmit nodes.
package consensus

import (
	"fmt"
	"log"

	"github.com/minimmit/minimmit/types"
)

// Node represents a complete Minimmit consensus node.
type Node struct {
	nodeID        types.NodeID
	deltaMs       int
	configuration *types.Configuration
	engine        *Engine
	store         types.Store
	transport     types.Transport
	keyPair       types.KeyPair
	selector      types.ValidatorSelector
	signerFactory types.SignerFactory
	verifierFactory types.VerifierFactory
}

// NodeOption configures a Node.
type NodeOption func(*Node)

// WithTransport sets a custom transport for the node.
func WithTransport(t types.Transport) NodeOption {
	return func(n *Node) {
		n.transport = t
	}
}

// WithKeyPair sets a custom key pair for the node.
func WithKeyPair(kp types.KeyPair) NodeOption {
	return func(n *Node) {
		n.keyPair = kp
	}
}

// WithSignerFactory sets a custom signer factory.
func WithSignerFactory(f types.SignerFactory) NodeOption {
	return func(n *Node) {
		n.signerFactory = f
	}
}

// WithVerifierFactory sets a custom verifier factory.
func WithVerifierFactory(f types.VerifierFactory) NodeOption {
	return func(n *Node) {
		n.verifierFactory = f
	}
}

// WithSelector sets a custom validator selector.
func WithSelector(s types.ValidatorSelector) NodeOption {
	return func(n *Node) {
		n.selector = s
	}
}

// WithStore sets the store for the node.
func WithStore(s types.Store) NodeOption {
	return func(n *Node) {
		n.store = s
	}
}

// NewNode creates a new Minimmit node.
// The store must be initialized with genesis configuration before creating the node.
// Configuration is loaded from the store (not passed as parameter).
func NewNode(
	nodeID types.NodeID,
	deltaMs int,
	opts ...NodeOption,
) (*Node, error) {
	node := &Node{
		nodeID:  nodeID,
		deltaMs: deltaMs,
	}

	// Apply options
	for _, opt := range opts {
		opt(node)
	}

	// Store is required
	if node.store == nil {
		return nil, fmt.Errorf("store is required (use WithStore option)")
	}

	// Load configuration from store
	config := node.store.LoadConfiguration()
	if config == nil {
		return nil, fmt.Errorf("store not initialized: call store.InitGenesis first")
	}
	node.configuration = config

	// Verify node is a member
	if !config.IsMember(nodeID) {
		return nil, fmt.Errorf("node %d is not a member of the configuration", nodeID)
	}

	// Crypto factories are required
	if node.signerFactory == nil {
		return nil, fmt.Errorf("signer factory is required (use WithSignerFactory option)")
	}
	if node.verifierFactory == nil {
		return nil, fmt.Errorf("verifier factory is required (use WithVerifierFactory option)")
	}

	// Key pair is required
	if node.keyPair == nil {
		return nil, fmt.Errorf("key pair is required (use WithKeyPair option)")
	}

	// Transport is required
	if node.transport == nil {
		return nil, fmt.Errorf("transport is required (use WithTransport option)")
	}

	// Selector is required
	if node.selector == nil {
		return nil, fmt.Errorf("selector is required (use WithSelector option)")
	}

	// Create signer and verifier using factories
	signer := node.signerFactory.NewSigner(nodeID, node.keyPair)
	verifier := node.verifierFactory.NewVerifier(config.PublicKeys)

	// Create consensus engine
	node.engine = NewEngine(
		nodeID,
		deltaMs,
		signer,
		verifier,
		node.verifierFactory,
		node.store,
		node.transport,
		config,
		node.selector,
	)

	return node, nil
}

// Start starts the node.
func (n *Node) Start() error {
	if err := n.transport.Start(); err != nil {
		return fmt.Errorf("failed to start transport: %w", err)
	}

	if err := n.engine.Start(); err != nil {
		return fmt.Errorf("failed to start engine: %w", err)
	}

	log.Printf("[Node %d] Started (n=%d, f=%d, delta=%dms)", n.nodeID, n.configuration.N, n.configuration.F, n.deltaMs)
	return nil
}

// Stop stops the node.
func (n *Node) Stop() {
	n.engine.Stop()
	n.transport.Stop()
	log.Printf("[Node %d] Stopped", n.nodeID)
}

// GetEngine returns the consensus engine.
func (n *Node) GetEngine() *Engine {
	return n.engine
}

// GetStore returns the message store.
func (n *Node) GetStore() types.Store {
	return n.store
}

// GetTransport returns the network transport.
func (n *Node) GetTransport() types.Transport {
	return n.transport
}

// GetPublicKey returns the node's public key as bytes.
func (n *Node) GetPublicKey() []byte {
	return n.keyPair.PublicKeyBytes()
}

// GetConfiguration returns the current configuration.
func (n *Node) GetConfiguration() *types.Configuration {
	return n.engine.GetConfiguration()
}

// SetFinalizeCallback sets a callback for when blocks are finalized.
func (n *Node) SetFinalizeCallback(cb func(*types.Block)) {
	n.engine.SetFinalizeCallback(cb)
}
