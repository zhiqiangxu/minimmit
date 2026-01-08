// Package ed25519 provides Ed25519 cryptographic implementations for Minimmit.
// This is an internal package used for testing. Production code should provide
// their own crypto implementations.
package ed25519

import (
	"crypto/ed25519"
	"crypto/rand"
	"fmt"

	"github.com/minimmit/minimmit/types"
)

// KeyPair holds an Ed25519 key pair.
// Implements types.KeyPair interface.
type KeyPair struct {
	publicKey  ed25519.PublicKey
	privateKey ed25519.PrivateKey
}

// GenerateKeyPair generates a new Ed25519 key pair.
func GenerateKeyPair() (*KeyPair, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, fmt.Errorf("failed to generate key pair: %w", err)
	}
	return &KeyPair{
		publicKey:  pub,
		privateKey: priv,
	}, nil
}

// PublicKeyBytes returns the public key as bytes.
func (kp *KeyPair) PublicKeyBytes() []byte {
	return kp.publicKey
}

// Sign signs the given data with the private key.
func (kp *KeyPair) Sign(data []byte) types.Signature {
	return ed25519.Sign(kp.privateKey, data)
}

// Verify verifies a signature against the public key.
func (kp *KeyPair) Verify(data []byte, sig types.Signature) bool {
	return ed25519.Verify(kp.publicKey, data, sig)
}

// Signer handles signing operations for a node using Ed25519.
// Implements types.Signer interface.
type Signer struct {
	keyPair types.KeyPair
	nodeID  types.NodeID
}

// NewSigner creates a new Ed25519 signer for a node.
func NewSigner(nodeID types.NodeID, keyPair types.KeyPair) *Signer {
	return &Signer{
		keyPair: keyPair,
		nodeID:  nodeID,
	}
}

// SignBlock signs a block and sets its signature field.
func (s *Signer) SignBlock(block *types.Block) {
	data := block.Hash()
	block.Signature = s.keyPair.Sign(data[:])
}

// SignMessage signs a message and sets its signature field.
func (s *Signer) SignMessage(msg *types.Message) {
	data := msg.SigningBytes()
	msg.Signature = s.keyPair.Sign(data)
}

// Verifier handles signature verification using Ed25519.
// Implements types.Verifier interface.
type Verifier struct {
	publicKeys map[types.NodeID]ed25519.PublicKey
}

// NewVerifier creates a new Ed25519 verifier with the given public keys.
func NewVerifier(publicKeys map[types.NodeID]ed25519.PublicKey) *Verifier {
	return &Verifier{
		publicKeys: publicKeys,
	}
}

// NewVerifierFromBytes creates a new Ed25519 verifier from byte slices.
func NewVerifierFromBytes(publicKeys map[types.NodeID][]byte) *Verifier {
	keys := make(map[types.NodeID]ed25519.PublicKey)
	for id, keyBytes := range publicKeys {
		keys[id] = ed25519.PublicKey(keyBytes)
	}
	return &Verifier{
		publicKeys: keys,
	}
}

// VerifyBlock verifies a block's signature.
func (v *Verifier) VerifyBlock(block *types.Block) bool {
	pubKey, ok := v.publicKeys[block.ProposerID]
	if !ok {
		return false
	}
	data := block.Hash()
	return ed25519.Verify(pubKey, data[:], block.Signature)
}

// VerifyMessage verifies a message's signature.
func (v *Verifier) VerifyMessage(msg *types.Message) bool {
	pubKey, ok := v.publicKeys[msg.SenderID]
	if !ok {
		return false
	}
	data := msg.SigningBytes()
	return ed25519.Verify(pubKey, data, msg.Signature)
}

// VerifyCertificate verifies all signatures in a certificate.
func (v *Verifier) VerifyCertificate(cert *types.Certificate) bool {
	if len(cert.Signers) != len(cert.Signatures) {
		return false
	}

	for i, signerID := range cert.Signers {
		pubKey, ok := v.publicKeys[signerID]
		if !ok {
			return false
		}

		// Reconstruct the signing bytes based on certificate type
		var msgType types.MessageType
		switch cert.Type {
		case types.CertificateTypeMNotarisation, types.CertificateTypeLNotarisation:
			msgType = types.MessageTypeVote
		case types.CertificateTypeNullification:
			msgType = types.MessageTypeNullify
		}

		msg := &types.Message{
			Type:      msgType,
			View:      cert.View,
			BlockHash: cert.BlockHash,
			SenderID:  signerID,
		}
		data := msg.SigningBytes()

		if !ed25519.Verify(pubKey, data, cert.Signatures[i]) {
			return false
		}
	}
	return true
}

// KeyRegistry manages Ed25519 key pairs for all nodes.
// Implements types.KeyRegistry interface.
type KeyRegistry struct {
	keys map[types.NodeID]*KeyPair
}

// NewKeyRegistry creates a new Ed25519 key registry.
func NewKeyRegistry() *KeyRegistry {
	return &KeyRegistry{
		keys: make(map[types.NodeID]*KeyPair),
	}
}

// GenerateKeys generates key pairs for n nodes.
func (kr *KeyRegistry) GenerateKeys(n int) error {
	for i := 0; i < n; i++ {
		kp, err := GenerateKeyPair()
		if err != nil {
			return err
		}
		kr.keys[types.NodeID(i)] = kp
	}
	return nil
}

// GetKeyPair returns the key pair for a node.
func (kr *KeyRegistry) GetKeyPair(nodeID types.NodeID) types.KeyPair {
	return kr.keys[nodeID]
}

// GetPublicKeys returns all public keys as bytes.
func (kr *KeyRegistry) GetPublicKeys() map[types.NodeID][]byte {
	pubKeys := make(map[types.NodeID][]byte)
	for id, kp := range kr.keys {
		pubKeys[id] = kp.PublicKeyBytes()
	}
	return pubKeys
}

// VerifierFactory creates Ed25519 verifiers.
// Implements types.VerifierFactory interface.
type VerifierFactory struct{}

// NewVerifier creates an Ed25519 verifier from public key bytes.
func (f *VerifierFactory) NewVerifier(publicKeys map[types.NodeID][]byte) types.Verifier {
	return NewVerifierFromBytes(publicKeys)
}

// SignerFactory creates Ed25519 signers.
// Implements types.SignerFactory interface.
type SignerFactory struct{}

// NewSigner creates an Ed25519 signer for the given node.
func (f *SignerFactory) NewSigner(nodeID types.NodeID, keyPair types.KeyPair) types.Signer {
	return NewSigner(nodeID, keyPair)
}
