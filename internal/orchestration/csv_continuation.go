package orchestration

import (
	"encoding/json"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
)

// CSVContinuation is the public identity of an owner observation. It is
// independent of the local proposal number (a refused first proposal is
// still revision zero at Onboarding). Never checkpoint owner prose or URLs.
type CSVContinuation struct {
	// Validated link for the current observation only.
	ReviewURL            string        `json:"-"`
	PracticeRef          string        `json:"practiceRef"`
	OnboardingVersionID  string        `json:"onboardingVersionId"`
	SourceID             string        `json:"sourceId"`
	ProfileHash          string        `json:"profileHash"`
	Version              int64         `json:"version"`
	Revision             int64         `json:"revision"`
	BasisHash            string        `json:"basisHash,omitempty"`
	ReceiptRef           string        `json:"receiptRef,omitempty"`
	OutcomeReceiptRef    string        `json:"outcomeReceiptRef,omitempty"`
	ChallengeStatus      string        `json:"challengeStatus"`
	AnomalyReviewPending *bool         `json:"anomalyReviewPending,omitempty"`
	Terminal             bool          `json:"terminal"`
	State                string        `json:"state"`
	WorkflowState        string        `json:"workflowState,omitempty"`
	ReasonCode           string        `json:"reasonCode,omitempty"`
	AllowedActions       []string      `json:"allowedActions,omitempty"`
	Next                 CSVDirective  `json:"next"`
	Resume               *CSVDirective `json:"resume,omitempty"`
}

type CSVDirective struct {
	Contract         string       `json:"contract"`
	Action           string       `json:"action"`
	Actor            string       `json:"actor,omitempty"`
	Reason           string       `json:"reasonCode"`
	Tool             string       `json:"tool,omitempty"`
	Outcome          string       `json:"outcome,omitempty"`
	Arguments        *CSVSelector `json:"arguments,omitempty"`
	PollAfterSeconds int          `json:"pollAfterSeconds,omitempty"`
	TerminalStates   []string     `json:"terminalStates,omitempty"`
	UserMessage      string       `json:"userMessage,omitempty"`
}
type CSVSelector struct {
	SourceID            string `json:"sourceId"`
	OnboardingVersionID string `json:"onboardingVersionId"`
}

const CSVTermRecheck = "CSV_REVIEW_TERMS_WAITING"
const CSVRename = "CSV_RENAME"

func (c CSVContinuation) RenameLink(link string) bool {
	u, err := url.Parse(link)
	return err == nil && validPractice(c.PracticeRef) && c.Revision > 0 && c.Revision <= 2147483647 && AtReviewOrigin(TableReviewOrigin(), link) && !strings.Contains(link, "#") &&
		u.RequestURI() == "/trusted-human/onboarding/?view=rename&practice="+c.PracticeRef+"&revision="+strconv.FormatInt(c.Revision, 10)
}

var csvFingerprint = regexp.MustCompile("^sha256:[0-9a-f]{64}$")
var csvSourceName = regexp.MustCompile("^[A-Za-z0-9_.:-]{1,160}$")
var csvSymbol = regexp.MustCompile("^[A-Z][A-Z0-9_]{1,79}$")

func (c CSVContinuation) IsPracticeRead(step CSVDirective) bool {
	return step.Contract == "ouf.next-step.v1" && step.Action == "CALL_TOOL" && step.Reason == "CSV_READ_PRACTICE" && step.Tool == "source.onboarding.read" && step.Arguments != nil && *step.Arguments == (CSVSelector{c.SourceID, c.PracticeRef})
}

// A resume is a read of the exact practice. Do not copy free text or
// extra arguments from an owner response or cached history.
func CSVResume(raw []byte, source, practice string) *CSVDirective {
	var n CSVDirective
	c := CSVContinuation{SourceID: source, PracticeRef: practice}
	if !validPractice(practice) || !csvSourceName.MatchString(source) || json.Unmarshal(raw, &n) != nil || !c.IsPracticeRead(n) {
		return nil
	}
	return &CSVDirective{Contract: n.Contract, Action: n.Action, Reason: n.Reason, Tool: n.Tool, Arguments: n.Arguments, UserMessage: "Rileggi questa pratica e verifica la revisione prima di continuare."}
}

func (c *CSVContinuation) For(source, practice, profile string) bool {
	return c != nil && c.SourceID == source && c.PracticeRef == practice && c.ProfileHash == profile
}

// A missing continuation denotes the older contract. Once either control
// field is present, a malformed selector must never fall back to that contract.
func ReadCSVContinuation(raw []byte) (*CSVContinuation, bool) {
	var fields map[string]json.RawMessage
	if !strictjson.Valid(raw) || json.Unmarshal(raw, &fields) != nil {
		return nil, false
	}
	if fields["terminal"] == nil && fields["resume"] == nil && fields["anomalyReviewPending"] == nil {
		return nil, true
	}
	var c CSVContinuation
	for _, k := range []string{"terminal", "revision", "version", "practiceRef", "onboardingVersionId", "sourceId", "profileHash", "challengeStatus", "state", "next"} {
		if fields[k] == nil || string(fields[k]) == "null" {
			return nil, false
		}
	}
	if json.Unmarshal(raw, &c) != nil || !validPractice(c.PracticeRef) || c.PracticeRef != c.OnboardingVersionID || !csvSourceName.MatchString(c.SourceID) ||
		!csvFingerprint.MatchString(c.ProfileHash) || c.Version < 1 || c.Revision < 0 || c.BasisHash != "" && !csvFingerprint.MatchString(c.BasisHash) ||
		c.ReceiptRef != "" && !validPractice(c.ReceiptRef) || c.OutcomeReceiptRef != "" && !validPractice(c.OutcomeReceiptRef) ||
		!csvSymbol.MatchString(c.State) || !csvSymbol.MatchString(c.ChallengeStatus) || c.Next.Contract != "ouf.next-step.v1" || !csvSymbol.MatchString(c.Next.Reason) {
		return nil, false
	}
	if c.WorkflowState != "" && !csvSymbol.MatchString(c.WorkflowState) || c.ReasonCode != "" && !csvSymbol.MatchString(c.ReasonCode) {
		return nil, false
	}
	allowed := c.AllowedActions[:0]
	for _, action := range c.AllowedActions {
		switch action {
		case "NONE", "READ_AGAIN", "RENEW_REVIEW", "WAIT_HUMAN_REVIEW", "HUMAN_RECHECK", "PREPARE_REVIEW", "REVISE_PROPOSAL", "WAIT_HUMAN_DECISION", "HUMAN_ACTIVATE", "HUMAN_GRANT_BUDGET", "REDRAFT_SAME_FILE", "CREATE_REVISION", "REQUEST_APPROVAL":
			allowed = append(allowed, action)
		}
	}
	c.AllowedActions = allowed
	if c.Terminal {
		if fields["resume"] != nil || c.Next.Action != "DONE" && c.Next.Action != "BLOCKED" {
			return nil, false
		}
	} else {
		c.Resume = CSVResume(fields["resume"], c.SourceID, c.PracticeRef)
		if c.Resume == nil || c.Next.Action == "DONE" {
			return nil, false
		}
	}
	n := &c.Next
	n.UserMessage = ""
	if n.Reason == CSVRename {
		if n.Actor != "HUMAN" || c.Terminal || c.State != "VERIFIED" || n.Action != "BLOCKED" || json.Unmarshal(fields["reviewUrl"], &c.ReviewURL) != nil || !c.RenameLink(c.ReviewURL) {
			return nil, false
		}
		n.Actor = "HUMAN_THS"
	} else if n.Actor != "" && n.Actor != "HUMAN_THS" && n.Actor != "AGENT" && n.Actor != "OPERATOR" {
		return nil, false
	}
	switch n.Action {
	case "CALL_TOOL", "POLL":
		if n.Tool == "source.onboarding.read" {
			if n.Arguments == nil || *n.Arguments != (CSVSelector{c.SourceID, c.PracticeRef}) {
				return nil, false
			}
		} else if n.Tool == "source.onboarding.review.prepare" && n.Action == "CALL_TOOL" {
			n.Arguments = nil // renewal arguments require separate, live validation
		} else {
			return nil, false
		}
	case "WAIT_FOR_HUMAN":
		var card struct {
			ChallengeID, ReviewURL, ExpiresAt string
			Next                              struct {
				Deadline  string
				Arguments struct{ PracticeRef, View string }
				Human     struct{ ReviewURL, ExpiresAt, DecisionKind string }
			}
		}
		if n.Tool != "ouf.wait" || json.Unmarshal(raw, &card) != nil || card.Next.Arguments.PracticeRef != c.PracticeRef || card.Next.Arguments.View != "OPEN" ||
			!CSVChallengeLink(card.Next.Human.ReviewURL, card.ChallengeID) || card.Next.Deadline != card.ExpiresAt || card.Next.Human.ExpiresAt != card.ExpiresAt {
			return nil, false
		}
		if _, err := time.Parse(time.RFC3339Nano, card.ExpiresAt); err != nil {
			return nil, false
		}
		if n.Reason == CSVTermRecheck {
			if c.State != "IN_REVIEW" || c.ChallengeStatus != "CREATED" || card.Next.Human.DecisionKind != "RECHECK" || fields["reviewUrl"] != nil && card.ReviewURL != card.Next.Human.ReviewURL {
				return nil, false
			}
			c.ReviewURL = card.Next.Human.ReviewURL
		} else if card.Next.Human.DecisionKind != "APPROVE_OR_REJECT" || card.Next.Human.ReviewURL != card.ReviewURL {
			return nil, false
		}
		n.Arguments = nil
	case "BLOCKED", "DONE":
		n.Arguments = nil
		n.Tool = ""
	default:
		return nil, false
	}
	if n.Action != "POLL" {
		n.TerminalStates = nil
		n.PollAfterSeconds = 0
	}
	if n.PollAfterSeconds < 0 || n.PollAfterSeconds > 3600 || len(n.TerminalStates) > 16 {
		return nil, false
	}
	for _, s := range n.TerminalStates {
		if !csvSymbol.MatchString(s) {
			return nil, false
		}
	}
	if n.Outcome == "REJECTED_BY_HUMAN" || n.Reason == "CSV_REJECTED" {
		if !c.Terminal || c.State != "REJECTED" || c.WorkflowState != "REJECTED" || n.Action != "DONE" || n.Reason != "CSV_REJECTED" || n.Outcome != "REJECTED_BY_HUMAN" {
			return nil, false
		}
	} else if n.Action != "DONE" {
		n.Outcome = ""
	} else if n.Outcome != "SUCCEEDED" && n.Outcome != "FAILED" && n.Outcome != "CANCELLED" {
		return nil, false
	}
	if c.WaitingForTerms() {
		var card struct {
			ChallengeExpired, ChallengeRenewable, HumanReviewPending, TermVerificationWaiting bool
			ExpiresAt                                                                         time.Time
		}
		if json.Unmarshal(raw, &card) != nil || !card.ChallengeExpired || card.ChallengeRenewable || card.HumanReviewPending || !card.TermVerificationWaiting ||
			card.ExpiresAt.IsZero() || time.Now().Add(time.Minute).Before(card.ExpiresAt) { // The clocks of two machines may differ.
			return nil, false
		}
	}
	if c.AnomalyReviewPending != nil && (c.State != "VISIBLE" || c.OutcomeReceiptRef == "" || *c.AnomalyReviewPending && (c.Terminal || n.Actor != "HUMAN_THS" || n.Reason != "CSV_VISIBLE_ANOMALIES")) {
		return nil, false
	}
	return &c, true
}

// A check may outlive the card. Only the owner can keep it open.
func (c CSVContinuation) WaitingForTerms() bool {
	return !c.Terminal && c.State == "IN_REVIEW" && c.WorkflowState == "IN_REVIEW" && (c.ChallengeStatus == "CREATED" || c.ChallengeStatus == "EXPIRED") &&
		c.Next.Action == "BLOCKED" && c.Next.Actor == "HUMAN_THS" && c.Next.Reason == CSVTermRecheck && slices.Contains(c.AllowedActions, "HUMAN_RECHECK")
}

func CSVChallengeLink(link, challenge string) bool {
	u, err := url.Parse(link)
	if err != nil || !AtReviewOrigin(TableReviewOrigin(), link) || strings.Contains(link, "#") {
		return false
	}
	id := u.Query().Get("challenge")
	return validPractice(id) && (challenge == "" || id == challenge) && u.RequestURI() == "/trusted-human/onboarding/?challenge="+id
}
