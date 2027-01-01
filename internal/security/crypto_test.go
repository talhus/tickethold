package security

import (
	"bytes"
	"encoding/base64"
	"testing"
)

const testKey = "0123456789abcdef0123456789abcdef" // 32 bytes

func mustNewTestCipher(t *testing.T) *TicketCipher {
	t.Helper()
	c, err := NewTicketCipher([]byte(testKey))
	if err != nil {
		t.Fatalf("NewTicketCipher failed: %v", err)
	}
	return c
}

func TestHashAPIKey(t *testing.T) {
	// TODO: Assert:
	// 1. Same input produces the exact same 64-char hex hash (deterministic).
	hash1 := HashAPIKey("key1")
	hash1a := HashAPIKey("key1")
	hash2 := HashAPIKey("key2")

	if hash1 != hash1a {
		t.Errorf("Expected same, got different, (%v -and- %v)", hash1, hash1a)
	}

	if len(hash1a) != 64 {
		t.Errorf("Expected length 64, got %v", len(hash1a))
	}

	if hash1 == hash2 {
		t.Errorf("Expected different, got same, (%v -and- %v)", hash1, hash2)
	}

	if hash1 == "key1" {
		t.Errorf("Expected key is not equal to input, but it is. Data breach risk")
	}

}

func TestNewTicketCipher_InvalidKeyLength(t *testing.T) {

	_, err := NewTicketCipher([]byte(""))
	if err == nil {
		t.Errorf("Expected NewTicketCipher to return an error for empty key")
	}

	_, err = NewTicketCipher(bytes.Repeat([]byte("A"), 16))
	if err == nil {
		t.Errorf("Expected NewTicketCipher to return an error for invalid key length")
	}
	_, err = NewTicketCipher(bytes.Repeat([]byte("A"), 33))
	if err == nil {
		t.Errorf("Expected NewTicketCipher to return an error for invalid key length")
	}

	_, err = NewTicketCipher(bytes.Repeat([]byte("A"), 32))
	if err != nil {
		t.Errorf("Expected nil, error got %v", err)
	}
}

func TestEncryptDecryptRoundTrip(t *testing.T) {
	tq := mustNewTestCipher(t)
	ticketCode := "TKT-ABCD-1234"

	encrpyted, err := tq.EncryptTicketCode(ticketCode)
	if err != nil {
		t.Errorf("Expected nil, error got %v", err)
	}
	decrypted, err := tq.DecryptTicketCode(encrpyted)
	if err != nil {
		t.Errorf("Expected nil, error got %v", err)
	}

	if encrpyted == ticketCode || encrpyted == "" {
		t.Error("Expected to encrpyed and ticket code not equal, got equal")
	}
	if ticketCode != decrypted {
		t.Errorf("expected ticketcode and decrypted are equal but not %v, and %v", ticketCode, decrypted)
	}
}

func TestEncrypt_SamePlaintextDifferentCiphertext(t *testing.T) {
	tq := mustNewTestCipher(t)
	d1, err1 := tq.EncryptTicketCode("sameplain")
	if err1 != nil {
		t.Errorf("Expected nil, error got %v", err1)
	}
	d2, err2 := tq.EncryptTicketCode("sameplain")
	if err2 != nil {
		t.Errorf("Expected nil, error got %v", err2)
	}

	if d1 == d2 {
		t.Errorf("Expected different, got same, (%v -and- %v)", d1, d2)
	}

	dec1, err := tq.DecryptTicketCode(d1)
	if err != nil {
		t.Errorf("Expected nil, error got %v", err)
	}
	dec2, err := tq.DecryptTicketCode(d2)
	if err != nil {
		t.Errorf("Expected nil, error got %v", err)
	}

	if dec1 != dec2 {
		t.Errorf("expected dec1 and dec2 are equal but not %v, and %v", dec1, dec2)
	}

}

func TestDecrypt_TamperedAndTruncatedCiphertext(t *testing.T) {
	// TODO: Assert DecryptTicketCode returns an error (and never panics) for:
	// 1. Empty string / invalid base64.
	tq := mustNewTestCipher(t)
	_, err := tq.DecryptTicketCode("")
	if err == nil {
		t.Errorf("Expected NewTicketCipher to return an error for empty key")
	}
	_, err = tq.DecryptTicketCode("!!!not-base64!!!")
	if err == nil {
		t.Errorf("Expected NewTicketCipher to return an error for invalid base64")
	}
	// 2. Valid base64 shorter than nonceSize.
	short := base64.StdEncoding.EncodeToString([]byte("short"))
	_, err = tq.DecryptTicketCode(short)
	if err == nil {
		t.Errorf("Expected error, short ciphertext")
	}
	// 3. Valid ciphertext with 1 byte flipped (proves GCM auth tag rejects tampering).
	encrypted, err := tq.EncryptTicketCode("TKT-1234")
	if err != nil {
		t.Fatalf("Expected nil, error got %v", err)
	}
	raw, err := base64.StdEncoding.DecodeString(encrypted)
	if err != nil {
		t.Fatalf("Expected nil, error got %v", err)
	}
	raw[len(raw)-1]++
	tampered := base64.StdEncoding.EncodeToString(raw)
	_, err = tq.DecryptTicketCode(tampered)
	if err == nil {
		t.Errorf("expected error, last byte has changed, but got nil")
	}
	// 4. Valid ciphertext decrypted with a DIFFERENT 32-byte key.
	otherCipher, err := NewTicketCipher(bytes.Repeat([]byte("a"), 32))
	if err != nil {
		t.Fatalf("expected nil, error got %v", err)
	}
	_, err = otherCipher.DecryptTicketCode(encrypted)
	if err == nil {
		t.Errorf("expected error, different key, but got nil")
	}
}
