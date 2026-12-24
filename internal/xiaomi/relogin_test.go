package xiaomi

import (
	"errors"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/xiaomi"
)

func TestIsAuthError(t *testing.T) {
	if !isAuthError(errors.New("401 Unauthorized")) {
		t.Fatal("401 must count as an expired session")
	}
	for _, e := range []error{nil, errors.New("500 Internal Server Error"), errors.New("xiaomi: 401 in message")} {
		if isAuthError(e) {
			t.Fatalf("%v must not count", e)
		}
	}
}

func TestDropCloud(t *testing.T) {
	clouds, relogins = nil, nil
	c1, c2 := &xiaomi.Cloud{}, &xiaomi.Cloud{}
	clouds = map[string]*xiaomi.Cloud{"u": c1}
	now := time.Now()

	if !dropCloud("u", c1, now) || clouds["u"] != nil {
		t.Fatal("first 401: session dropped, sign in again")
	}
	clouds["u"] = c2
	if dropCloud("u", c2, now.Add(10*time.Second)) || clouds["u"] != c2 {
		t.Fatal("second 401 within a minute: keep the session, no new sign-in")
	}
	if !dropCloud("u", c2, now.Add(61*time.Second)) || clouds["u"] != nil {
		t.Fatal("after a minute: sign in again")
	}
	clouds["u"] = c2
	if !dropCloud("u", c1, now.Add(62*time.Second)) || clouds["u"] != c2 {
		t.Fatal("an old session's 401 must not drop the new session")
	}
	clouds, relogins = nil, nil
}
