package types

// Transport defines the interface for network communication.
// Implementations must be provided by the caller (e.g., TCP, UDP, in-memory for testing).
type Transport interface {
	// Broadcast sends a message to all nodes.
	Broadcast(msg *Message) error

	// Send sends a message to a specific node.
	Send(nodeID NodeID, msg *Message) error

	// Receive returns a channel for receiving messages.
	Receive() <-chan *Message

	// Start starts the transport.
	Start() error

	// Stop stops the transport.
	Stop() error
}
