package nextstep

import (
	"crypto/rand"
	"encoding/base64"
	"strings"
	"testing"
	"time"
)

func TestPollWithoutStart(t *testing.T) {
	s, err := NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	binding := []byte("reader")
	for _, missing := range []int64{0, time.Time{}.UnixMilli()} {
		ref := WaitRef{Since: missing, Read: "source.analysis.read", Terminal: []string{"DONE"}}
		token, err := s.sealWait(ref, binding, false)
		if err != nil {
			t.Fatal(err)
		}
		before := time.Now().UnixMilli()
		got, err := s.Open(token, binding)
		if err != nil || got.Since < before || got.Since > time.Now().UnixMilli() {
			t.Errorf("missing start %d reopened at %d: %v", missing, got.Since, err)
		}
		if msg := ref.Background("", false)["userMessage"].(string); strings.Contains(msg, "Dalle ") {
			t.Errorf("invented start: %s", msg)
		}
	}
}

func TestWaitRefAcceptsLegacyLinkField(t *testing.T) {
	s, err := NewSigner(make([]byte, 32))
	if err != nil {
		t.Fatal(err)
	}
	binding := []byte("reader")
	nonce := make([]byte, s.cipher.NonceSize())
	rand.Read(nonce)
	body := []byte(`{"fl":2000000000,"r":"source.file.upload.status","n":"2030-01-01T00:00:00Z"}`)
	token := base64.RawURLEncoding.EncodeToString(s.cipher.Seal(nonce, nonce, body, binding))
	ref, err := s.Open(token, binding)
	if err != nil || ref.Read != "source.file.upload.status" || ref.NotBefore != "2030-01-01T00:00:00Z" {
		t.Fatal("legacy reference lost its owner bound", err)
	}
}

// A chat may relay only userMessage before ouf.wait: without the link the person is stuck.
func TestHumanWaitMessageCarriesTheLink(t *testing.T) {
	const link = "https://gateway.example.test/trusted-human/managed-files/?handoff=7f0f5f7e-9b0e-4c57-8a53-0c4f4c1f8a11"
	end := time.Date(2026, 12, 22, 18, 0, 0, 0, time.UTC).Format(time.RFC3339Nano)
	for _, decision := range []string{"CHOOSE_FILE", "ENTER_SOURCE_CREDENTIAL", "CONFIRM_SOURCE_TIME_ZERO", "REVIEW"} {
		r := WaitRef{Decision: decision, Reason: "HUMAN", URL: link, Deadline: end}
		if text := r.Next("token")["userMessage"].(string); !strings.Contains(text, link) {
			t.Fatal(decision, text)
		}
		r.URL = link + strings.Repeat("a", 400)
		if text := r.Next("token")["userMessage"].(string); len([]rune(text)) > 400 || strings.Contains(text, "Link:") {
			t.Fatal("message over the contract limit", decision, text)
		}
	}
}
