package token

import (
	"testing"
	"time"
)

func TestSignVerify(t *testing.T) {
	secret := []byte("s3cret")
	tok := Sign(secret, 42, 100, time.Minute)
	if !Verify(secret, tok, 42, 100) {
		t.Fatal("valid token rejected")
	}
	// 错误 uid
	if Verify(secret, tok, 43, 100) {
		t.Fatal("token accepted for wrong uid")
	}
	// 错误 gateID
	if Verify(secret, tok, 42, 101) {
		t.Fatal("token accepted for wrong gateID")
	}
	// 错误 secret
	if Verify([]byte("other"), tok, 42, 100) {
		t.Fatal("token accepted with wrong secret")
	}
}

func TestExpired(t *testing.T) {
	secret := []byte("s")
	tok := Sign(secret, 1, 1, -time.Second) // 已过期
	if Verify(secret, tok, 1, 1) {
		t.Fatal("expired token accepted")
	}
}

func TestMalformed(t *testing.T) {
	secret := []byte("s")
	for _, bad := range []string{"", "abc", "123", "x.y", "123.y"} {
		if Verify(secret, bad, 1, 1) {
			t.Fatalf("malformed token %q accepted", bad)
		}
	}
}
