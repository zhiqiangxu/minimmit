// Package network provides network transport implementations for Minimmit.
// This is an internal package with reference implementations for testing and demos.
package network

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"net"
	"sync"

	"github.com/minimmit/minimmit/types"
)

// LocalTransport is an in-memory transport for testing.
type LocalTransport struct {
	nodeID   types.NodeID
	peers    map[types.NodeID]*LocalTransport
	incoming chan *types.Message
	mu       sync.RWMutex
	running  bool
}

// NewLocalTransport creates a new local transport.
func NewLocalTransport(nodeID types.NodeID) *LocalTransport {
	return &LocalTransport{
		nodeID:   nodeID,
		peers:    make(map[types.NodeID]*LocalTransport),
		incoming: make(chan *types.Message, 1000),
	}
}

// Connect connects this transport to another local transport.
func (t *LocalTransport) Connect(peer *LocalTransport) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.peers[peer.nodeID] = peer
}

// ConnectAll connects all transports to each other.
func ConnectAll(transports []*LocalTransport) {
	for i, t1 := range transports {
		for j, t2 := range transports {
			if i != j {
				t1.Connect(t2)
			}
		}
	}
}

// Broadcast sends a message to all peers.
func (t *LocalTransport) Broadcast(msg *types.Message) error {
	t.mu.RLock()
	if !t.running {
		t.mu.RUnlock()
		return nil
	}
	t.mu.RUnlock()

	for _, peer := range t.peers {
		peer.mu.RLock()
		running := peer.running
		peer.mu.RUnlock()

		if !running {
			continue
		}

		// Non-blocking send with panic recovery for closed channel
		func() {
			defer func() { recover() }()
			select {
			case peer.incoming <- msg:
			default:
				// Drop message if buffer full (simulates network congestion)
			}
		}()
	}
	return nil
}

// Send sends a message to a specific peer.
func (t *LocalTransport) Send(nodeID types.NodeID, msg *types.Message) error {
	t.mu.RLock()
	if !t.running {
		t.mu.RUnlock()
		return nil
	}
	peer, ok := t.peers[nodeID]
	t.mu.RUnlock()

	if !ok {
		return fmt.Errorf("peer %d not found", nodeID)
	}

	peer.mu.RLock()
	running := peer.running
	peer.mu.RUnlock()

	if !running {
		return nil
	}

	// Non-blocking send with panic recovery
	var err error
	func() {
		defer func() { recover() }()
		select {
		case peer.incoming <- msg:
		default:
			err = fmt.Errorf("peer %d buffer full", nodeID)
		}
	}()
	return err
}

// Receive returns the channel for receiving messages.
func (t *LocalTransport) Receive() <-chan *types.Message {
	return t.incoming
}

// Start starts the transport.
func (t *LocalTransport) Start() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.running = true
	return nil
}

// Stop stops the transport.
func (t *LocalTransport) Stop() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.running = false
	close(t.incoming)
	return nil
}

// TCPTransport implements network transport over TCP.
type TCPTransport struct {
	nodeID    types.NodeID
	addr      string
	peerAddrs map[types.NodeID]string
	incoming  chan *types.Message
	listener  net.Listener
	conns     map[types.NodeID]net.Conn
	mu        sync.RWMutex
	running   bool
	wg        sync.WaitGroup
}

// NewTCPTransport creates a new TCP transport.
func NewTCPTransport(nodeID types.NodeID, addr string, peerAddrs map[types.NodeID]string) *TCPTransport {
	return &TCPTransport{
		nodeID:    nodeID,
		addr:      addr,
		peerAddrs: peerAddrs,
		incoming:  make(chan *types.Message, 1000),
		conns:     make(map[types.NodeID]net.Conn),
	}
}

// Start starts the TCP transport.
func (t *TCPTransport) Start() error {
	listener, err := net.Listen("tcp", t.addr)
	if err != nil {
		return fmt.Errorf("failed to listen on %s: %w", t.addr, err)
	}
	t.listener = listener
	t.running = true

	// Accept incoming connections
	t.wg.Add(1)
	go t.acceptLoop()

	// Connect to peers
	for nodeID, addr := range t.peerAddrs {
		if nodeID != t.nodeID {
			go t.connectToPeer(nodeID, addr)
		}
	}

	return nil
}

func (t *TCPTransport) acceptLoop() {
	defer t.wg.Done()

	for t.running {
		conn, err := t.listener.Accept()
		if err != nil {
			if t.running {
				continue
			}
			return
		}
		t.wg.Add(1)
		go t.handleConn(conn)
	}
}

func (t *TCPTransport) connectToPeer(nodeID types.NodeID, addr string) {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return
	}

	t.mu.Lock()
	t.conns[nodeID] = conn
	t.mu.Unlock()
}

func (t *TCPTransport) handleConn(conn net.Conn) {
	defer t.wg.Done()
	defer conn.Close()

	decoder := gob.NewDecoder(conn)
	for t.running {
		var msg types.Message
		if err := decoder.Decode(&msg); err != nil {
			return
		}
		select {
		case t.incoming <- &msg:
		default:
		}
	}
}

// Broadcast sends a message to all peers.
func (t *TCPTransport) Broadcast(msg *types.Message) error {
	t.mu.RLock()
	defer t.mu.RUnlock()

	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(msg); err != nil {
		return err
	}
	data := buf.Bytes()

	for _, conn := range t.conns {
		conn.Write(data)
	}
	return nil
}

// Send sends a message to a specific peer.
func (t *TCPTransport) Send(nodeID types.NodeID, msg *types.Message) error {
	t.mu.RLock()
	conn, ok := t.conns[nodeID]
	t.mu.RUnlock()

	if !ok {
		return fmt.Errorf("no connection to peer %d", nodeID)
	}

	return gob.NewEncoder(conn).Encode(msg)
}

// Receive returns the channel for receiving messages.
func (t *TCPTransport) Receive() <-chan *types.Message {
	return t.incoming
}

// Stop stops the TCP transport.
func (t *TCPTransport) Stop() error {
	t.running = false
	if t.listener != nil {
		t.listener.Close()
	}

	t.mu.Lock()
	for _, conn := range t.conns {
		conn.Close()
	}
	t.mu.Unlock()

	t.wg.Wait()
	close(t.incoming)
	return nil
}
