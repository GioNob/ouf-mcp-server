package orchestration

import (
	"encoding/json"

	"github.com/GioNob/ouf-mcp-server/internal/fileprivacy"
)

func fileOperation(id string) bool {
	switch id {
	case HandoffIssueCapability, "ouf.managed-source.file.upload", "ouf.managed-source.file.profile", "ouf.managed-source.preview", "ouf.onboarding.revision.prepare", "ouf.onboarding.revision.read":
		return true
	}
	return false
}

// Older attempts can contain an owner code recorded before the file filter.
func projectFileAdmission(in Invocation, a *AdmissionDecision) {
	if in.RowOperation.DestinationRead() {
		if CSVVersionCode(a.Observation.Code) {
			return
		}
	} else if !fileOperation(in.CapabilityID) {
		return
	}
	a.Observation.Code = fileprivacy.SavedCode(a.Observation.Code)
}

// Apply the file contract before ObserveOwner, replay references, reconciliation
// and audit. Preserve the transport byte count separately for admission.
func projectFileResponse(in Invocation, r GatewayResponse, pickerURL string) GatewayResponse {
	destinations := in.RowOperation.DestinationRead()
	if !destinations && !fileOperation(in.CapabilityID) {
		return r
	}
	// Backend correlation is assigned locally by Dispatch.
	r.BackendRequestID = ""
	var out fileprivacy.Object
	if p := r.Problem; p != nil {
		code := fileprivacy.Code(p.Code)
		if destinations && CSVVersionCode(p.Code) {
			code = p.Code
		}
		r.Problem = &Problem{Status: p.Status, Code: code, PolicyVersion: p.PolicyVersion, RetryAfter: p.RetryAfter, exchange: p.exchange}
		if destinations {
			r.Body = nil
			return r
		}
		out = fileprivacy.Problem(fileprivacy.Decode(r.Body), fileprivacy.Decode(in.Arguments), r.Problem.Code)
	} else if destinations {
		if r.Status == 200 && in.RowOperation == RowDestinationSelection {
			r.Body = fileprivacy.DestinationSelection(r.Body)
		} else if r.Status == 200 {
			r.Body = fileprivacy.Destinations(r.Body)
		} else {
			r.Body = nil
		}
		return r
	} else if in.ProjectRevision != nil && (in.CapabilityID == "ouf.onboarding.revision.prepare" || in.CapabilityID == "ouf.onboarding.revision.read") {
		projected, err := in.ProjectRevision(r.Body)
		if err == nil {
			r.Body = projected
			return r
		}
	} else if o := fileprivacy.Decode(r.Body); o != nil {
		switch in.CapabilityID {
		case HandoffIssueCapability:
			out = fileprivacy.Handoff(o, pickerURL)
		case "ouf.onboarding.revision.prepare", "ouf.onboarding.revision.read":
			out = fileprivacy.Revision(o, fileprivacy.Decode(in.Arguments))
		case "ouf.managed-source.preview", "ouf.managed-source.file.profile":
			if pickerURL == "" {
				pickerURL = TableReviewOrigin() + "/trusted-human/managed-files/"
			}
			out = fileprivacy.ProfileRead(o, fileprivacy.Decode(in.Arguments), pickerURL)
		default:
			out = fileprivacy.Profile(o)
		}
	}
	if out == nil {
		r.Problem = &Problem{Status: r.Status, Code: "OWNER_RESULT_INVALID"}
		r.Body = nil
	} else {
		r.Body, _ = json.Marshal(out)
	}
	return r
}
