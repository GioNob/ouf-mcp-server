package nextstep

import (
	"strconv"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/manifest"
)

const analysisRunRunning = "ANALYSIS_RUN_RUNNING"

func (e Engine) RunNext(r analysis.RunRecord) Object {
	const read = "source.analysis.read"
	switch r.State {
	case "COMPLETE", "PARTIAL":
		return e.ownerCall("ANALYSIS_SUMMARY", read, Object{"analysisId": r.ID(), "view": "SUMMARY"}, nil)
	case "BLOCKED":
		return ManualBlock(r.Reason, "Verifica il motivo di arresto del piano.", "OPERATOR")
	}
	if !e.clock().Before(r.Deadline) {
		return ManualBlock("WAIT_DEADLINE_EXPIRED", "Il tempo di attesa del piano ? terminato.", "OPERATOR")
	}
	reason := r.Reason
	if reason == "" || reason == AnalysisRunning {
		reason = analysisRunRunning
	}
	obs := Object{"state": r.State, "version": strconv.FormatInt(r.Seq, 10), "deadline": r.Deadline.UTC().Format(time.RFC3339Nano)}
	if !r.NotBefore.IsZero() {
		obs["notBefore"] = r.NotBefore.UTC().Format(time.RFC3339Nano)
	}
	return e.ownerPoll(reason, read, Object{"analysisId": r.ID(), "view": "STATUS"}, obs, []string{"COMPLETE", "PARTIAL", "BLOCKED"})
}

func (e Engine) RunPlanNext(args Object, due time.Time) Object {
	const plan = "source.analysis.plan"
	if due.IsZero() {
		return e.ownerCall("ANALYSIS_ALL_COLUMNS", plan, args, nil)
	}
	return e.ownerCall("ANALYSIS_BACKOFF", plan, args, Object{"notBefore": due.UTC().Format(time.RFC3339Nano)})
}

func (e Engine) RenewalStatusNext(id string) Object {
	return e.ownerCall("ANALYSIS_OBSERVATION", "source.analysis.read", Object{"analysisId": id, "view": "STATUS"}, nil)
}

func (e Engine) RenewalNext(p analysis.RenewalProposal, reviewBase string) Object {
	const read = "source.analysis.read"
	args := Object{"analysisId": p.AnalysisID, "view": "STATUS"}
	message := "Il budget è esaurito. Apri la proposta di rinnovo nella THS."
	blocked := Block(analysis.ErrRunExhausted.Error(), read, message)
	blocked["actor"] = "HUMAN_THS"
	blocked["alternatives"].([]Object)[0]["arguments"] = args
	if p.State == "CHANGES_REQUESTED" {
		revise := Object{"analysisId": p.AnalysisID, "incidentId": p.IncidentID, "proposalVersion": p.Version, "requestedChanges": p.RequestedChanges}
		revise["commandKey"] = e.CommandKey(analysis.RenewalTool, revise, nil, nil)
		if e.Valid(analysis.RenewalTool, revise) {
			return e.ownerCall("ANALYSIS_CHANGES_REQUESTED", analysis.RenewalTool, revise, nil)
		}
	}
	if p.State == "OPEN" && reviewBase != "" {
		obs := Object{"state": "BLOCKED", "version": strconv.FormatInt(p.ExpectedSeq, 10), "reviewUrl": reviewBase + p.ReviewRef, "expiresAt": p.Expires.UTC().Format(time.RFC3339Nano)}
		wait := e.Issue(manifest.Rule{Tool: read, Action: "WAIT_FOR_HUMAN", Decision: "REVIEW_ANALYSIS_RENEWAL", Reason: p.Reason}, args, obs)
		if wait["action"] == "WAIT_FOR_HUMAN" {
			delete(wait, "contract")
			delete(wait, "deadline")
			blocked["alternatives"] = append([]Object{wait}, blocked["alternatives"].([]Object)...)
		} else {
			return wait
		}
	} else {
		blocked["userMessage"] = "Consulta lo stato del piano e la disponibilità della revisione."
	}
	return blocked
}
