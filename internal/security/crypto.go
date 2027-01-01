package security

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"io"
)


type TicketCipher struct {
	aead cipher.AEAD
}

func NewTicketCipher(key []byte) (*TicketCipher, error) {
	if len(key) != 32 {
		return nil, errors.New("key must be 32 bytes")
	}

	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}

	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &TicketCipher{aead: gcm}, nil
}

// HashAPIKey produces a one-way SHA-256 hash of a raw API key for storage/comparison.
func HashAPIKey(rawKey string) string {
	newSha256 := sha256.Sum256([]byte(rawKey))
	return hex.EncodeToString(newSha256[:])
}

// EncryptTicketCode encrypts a plaintext ticket code with AES-256-GCM.
func (c *TicketCipher) EncryptTicketCode(plain string) (string, error) {
	//nil guard
	if c == nil || c.aead == nil {
		return "", errors.New("nil pointer or aead")
	}

	//generate nonce
	nonce := make([]byte, c.aead.NonceSize())
	_, err := io.ReadFull(rand.Reader, nonce)
	if err != nil {
		return "", err
	}

	seal := c.aead.Seal(nonce, nonce, []byte(plain), nil)
	return base64.StdEncoding.EncodeToString(seal), nil

}

// DecryptTicketCode decrypts an AES-256-GCM encrypted ticket code produced by EncryptTicketCode.
func (c *TicketCipher) DecryptTicketCode(cipher string) (string, error) {
	if c == nil || c.aead == nil {
		return "", errors.New("nil pointer or aead")
	}
	nonceSize := c.aead.NonceSize()
	raw, err := base64.StdEncoding.DecodeString(cipher)
	if err != nil {
		return "", err
	}
	if len(raw) < nonceSize {
		return "", errors.New("ciphertext too short")
	}
	cipherText := raw[nonceSize:]
	nonce := raw[:nonceSize]
	b, err := c.aead.Open(nil, nonce, cipherText, nil)
	if err != nil {
		return "", err
	}
	return string(b), nil
}
