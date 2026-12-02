// Package token 提供登录 token 的签发与校验（spec §8.2）。
//
// token 绑定 uid + gateID + 过期时间，防伪造与跨 gate 误用。
// 放在框架层供 game（签发）与 gate（校验）共用，避免服务间循环依赖。
package token

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Sign 签发 token，格式：<exp>.<hex(HMAC-SHA256(uid|gateID|exp))>。
func Sign(secret []byte, uid int64, gateID uint64, ttl time.Duration) string {
	exp := time.Now().Add(ttl).Unix()
	return fmt.Sprintf("%d.%s", exp, sig(secret, uid, gateID, exp))
}

// Verify 校验 token 是否匹配 uid+gateID 且未过期。
func Verify(secret []byte, tok string, uid int64, gateID uint64) bool {
	parts := strings.SplitN(tok, ".", 2)
	if len(parts) != 2 {
		return false
	}
	exp, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return false
	}
	if time.Now().Unix() > exp {
		return false
	}
	return hmac.Equal([]byte(parts[1]), []byte(sig(secret, uid, gateID, exp)))
}

func sig(secret []byte, uid int64, gateID uint64, exp int64) string {
	mac := hmac.New(sha256.New, secret)
	fmt.Fprintf(mac, "%d|%d|%d", uid, gateID, exp)
	return hex.EncodeToString(mac.Sum(nil))
}
