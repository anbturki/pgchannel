package realtimews

import (
	"encoding/base64"
	"net/http"
	"strings"
)

// The handshake's header names and values, RFC 6455 section 4.2.1.
const (
	headerConnection    = "Connection"
	headerUpgrade       = "Upgrade"
	headerVersion       = "Sec-WebSocket-Version"
	headerKey           = "Sec-WebSocket-Key"
	upgradeToken        = "upgrade"
	websocketToken      = "websocket"
	websocketVersion    = "13"
	websocketKeyBytes   = 16
	headerListSeparator = ","
)

// handshakeRefusal is the code an upgrade request that coder/websocket v1.8.14 would refuse
// takes, so its plain-text answers are never reached: not an upgrade 426 with Upgrade named (RFC 9110
// section 15.5.22), any other fault 400 with the version the server speaks.
func handshakeRefusal(w http.ResponseWriter, r *http.Request) string {
	isUpgrade := r.ProtoAtLeast(1, 1) && hasToken(r.Header, headerConnection, upgradeToken) &&
		hasToken(r.Header, headerUpgrade, websocketToken)
	if !isUpgrade {
		w.Header().Set(headerConnection, headerUpgrade)
		w.Header().Set(headerUpgrade, websocketToken)
		return codeUpgradeRequired
	}
	if r.Header.Get(headerVersion) != websocketVersion || !hasOneValidKey(r.Header) {
		w.Header().Set(headerVersion, websocketVersion)
		return codeBadRequest
	}
	return ""
}

func hasToken(header http.Header, name, token string) bool {
	for _, value := range header.Values(name) {
		for _, listed := range strings.Split(value, headerListSeparator) {
			if strings.EqualFold(strings.TrimSpace(listed), token) {
				return true
			}
		}
	}
	return false
}

func hasOneValidKey(header http.Header) bool {
	keys := header.Values(headerKey)
	if len(keys) != 1 {
		return false
	}
	decoded, err := base64.StdEncoding.DecodeString(strings.TrimSpace(keys[0]))
	return err == nil && len(decoded) == websocketKeyBytes
}
