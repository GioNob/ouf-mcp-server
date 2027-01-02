package nextstep

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/analysis"
	"github.com/GioNob/ouf-mcp-server/internal/orchestration"
)

// FailureClass says who makes a refused step proceed (D-155, voce 111). No
// service or practice waits for a person, except for a decision of a person
// or a fault that only a person can repair.
type FailureClass string

const (
	// The request is malformed: the agent corrects the named arguments.
	FailureCorrect FailureClass = "CORRECT"
	// A temporary unavailability: ouf.wait, then the same step, with waits
	// growing up to RetryLongestWait.
	FailureRetry FailureClass = "RETRY"
	// Definitive: a person refused or revoked, the data is not valid or the
	// content changed. The rule of the code says how to continue.
	FailureFinal FailureClass = "FINAL"
	// An installation fault that a person must repair. Only these reach the
	// operator, with the fault described.
	FailureRepair FailureClass = "REPAIR"
)

type failureEntry struct {
	class  FailureClass
	repair string // for FailureRepair: what the operator must repair
}

// failureTable is the single classification of governed failure codes. A code
// missing here keeps the rule of its owner; an unrecognized analysis error
// (analysis.SafeError) is listed as a retry.
var failureTable = map[string]failureEntry{
	// Malformed requests of the agent.
	"INVALID_TOOL_ARGUMENTS":                     {class: FailureCorrect},
	analysis.ErrInvalid.Error():                  {class: FailureCorrect},
	analysis.ErrCursor.Error():                   {class: FailureCorrect},
	analysis.ErrKeyReuse.Error():                 {class: FailureCorrect},
	analysis.ErrReformulationTermTooLong.Error(): {class: FailureCorrect},
	"HANDOFF_ID_INVALID":                         {class: FailureCorrect},
	"WAIT_REFERENCE_INVALID":                     {class: FailureCorrect},
	"PRIVATE_INPUT_REQUIRED":                     {class: FailureCorrect},

	// Temporary unavailability.
	"ANALYSIS_OPERATION_HELD":                  {class: FailureRetry}, // unrecognized analysis error
	"ANALYSIS_STORE_UNAVAILABLE":               {class: FailureRetry},
	"ANALYSIS_READ_FAILED":                     {class: FailureRetry},
	"ANALYSIS_CLOCK_UNVERIFIED":                {class: FailureRetry},
	"ANALYSIS_DEPENDENCY_READINESS_UNVERIFIED": {class: FailureRetry},
	analysis.ErrCapacity.Error():               {class: FailureRetry},
	"OWNER_REQUEST_FAILED":                     {class: FailureRetry},
	"OWNER_TIMEOUT":                            {class: FailureRetry},
	"OWNER_CLOCK_UNAVAILABLE":                  {class: FailureRetry},
	CSVGenerationChanged:                       {class: FailureRetry},
	CSVGenerationNotVisible:                    {class: FailureRetry},
	"TRANSIENT_OWNER_WAIT":                     {class: FailureRetry},
	orchestration.DiscoveryFrameWait:           {class: FailureRetry},
	"RATE_LIMITED":                             {class: FailureRetry},
	"TOOL_EXECUTION_FAILED":                    {class: FailureRetry},
	"WAIT_CAPACITY_REACHED":                    {class: FailureRetry},
	"WAIT_OBSERVATION_UNAVAILABLE":             {class: FailureRetry},
	"WAIT_ADMISSION_UNAVAILABLE":               {class: FailureRetry},

	// Definitive outcomes with their own continuation.
	analysis.ErrEpochChanged.Error():           {class: FailureFinal},
	analysis.ErrProfile.Error():                {class: FailureFinal},
	analysis.ErrExpired.Error():                {class: FailureFinal},
	analysis.ErrConflict.Error():               {class: FailureFinal},
	analysis.ErrNotFound.Error():               {class: FailureFinal},
	analysis.ErrScope.Error():                  {class: FailureFinal},
	analysis.ErrReplanState.Error():            {class: FailureFinal},
	analysis.ErrPolicyUnchanged.Error():        {class: FailureFinal},
	analysis.ErrReformulationExhausted.Error(): {class: FailureFinal},
	analysis.ErrFenced.Error():                 {class: FailureFinal},
	orchestration.ErrUnauthorized.Error():      {class: FailureFinal},
	"AUTHORIZATION_DENIED":                     {class: FailureFinal},
	"NO_APPLICABLE_GRANT":                      {class: FailureFinal},
	"WAIT_DEADLINE_EXPIRED":                    {class: FailureFinal},

	// Faults that a person must repair.
	orchestration.ErrServiceCredential.Error():  {FailureRepair, "La credenziale di servizio dell’MCP è stata rifiutata. L’operatore deve rinnovarla."},
	orchestration.ErrTransportPermanent.Error(): {FailureRepair, "Il collegamento sicuro con un servizio interno non è verificabile. L’operatore deve controllarne i certificati."},
	analysis.ErrUnavailable.Error():             {FailureRepair, "La funzione richiesta non è attiva in questa installazione. L’operatore deve attivarla."},
	"ANALYSIS_CONFIGURATION_INVALID":            {FailureRepair, "La configurazione dell’analisi non è valida. L’operatore deve correggerla."},
	"ANALYSIS_AUTHORIZATION_TLS_UNVERIFIED":     {FailureRepair, "Il certificato del servizio di autorizzazione non è verificabile. L’operatore deve controllarlo."},
	"ANALYSIS_AUTHORIZATION_RESPONSE_INVALID":   {FailureRepair, "Il servizio di autorizzazione risponde in un formato non valido. L’operatore deve controllarne la versione."},
	"NEXT_CONTRACT_INVALID":                     {FailureRepair, "Il server ha prodotto un passo successivo non valido. L’operatore deve segnalarlo come difetto dell’MCP."},
	"WAIT_CONFIGURATION_REQUIRED":               {FailureRepair, "La chiave delle attese non è configurata. L’operatore deve configurarla."},
}

// ClassifyFailure returns the class of a governed code and, for a repair,
// what the operator must repair. Unknown codes report ok=false.
func ClassifyFailure(code string) (class FailureClass, repair string, ok bool) {
	entry, ok := failureTable[code]
	return entry.class, entry.repair, ok
}

// OWNER_REQUEST_FAILED masks both refusals and outages. Only this fallback
// defers to the HTTP status and an explicit refusal to retry. Named waits
// (including CSV generation changes on 404/409) have their own contract.
func observedFailureClass(code string, obs Object) FailureClass {
	if code != "OWNER_REQUEST_FAILED" {
		class, _, _ := ClassifyFailure(code)
		return class
	}
	if obs["retryable"] == false {
		return FailureFinal
	}
	if raw := get(obs, nil, "Status|status"); raw != nil {
		status, err := strconv.Atoi(fmt.Sprint(raw))
		// Zero or a domain state supplies no HTTP refusal. Treat it as
		// missing, while preserving numeric HTTP codes encoded as strings.
		if err == nil && status != 0 && !orchestration.ExchangeTransient(status, nil) {
			return FailureFinal
		}
	}
	return FailureRetry
}

// Retry waits grow up to 15 minutes (D-155).
const RetryLongestWait = 15 * time.Minute

var retryWaits = [...]time.Duration{5 * time.Second, 15 * time.Second, time.Minute, 5 * time.Minute, RetryLongestWait}

// retryExhausted reports that the waits before this attempt fill the window.
func retryExhausted(attempt int, window time.Duration) bool {
	var spent time.Duration
	for n := 0; n < attempt && spent < window; n++ {
		spent += RetryWait(n)
	}
	return spent >= window
}

// FailureCode reads the code of a failed result, however its owner spells it.
func FailureCode(obs Object) string {
	code, _ := get(obs, nil, "reasonCode|code|Code").(string)
	return code
}

// RetryWait is the wait before the given retry, counted from zero.
func RetryWait(attempt int) time.Duration {
	return retryWaits[min(max(attempt, 0), len(retryWaits)-1)]
}

var argumentName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,63}$`)
var quotedName = regexp.MustCompile(`"([A-Za-z][A-Za-z0-9_]{0,63})"`)
var propertyPath = regexp.MustCompile(`validating /properties/([A-Za-z][A-Za-z0-9_]{0,63})`)

// ArgumentProblems names the arguments of a rejected request, never their
// values: missing, invalid and unexpected names from a schema error.
func ArgumentProblems(message string) Object {
	out := Object{}
	add := func(kind string, names []string) {
		names = slices.DeleteFunc(slices.Compact(names), func(name string) bool { return !argumentName.MatchString(name) })
		if len(names) > 0 && len(names) <= 16 {
			out[kind] = names
		}
	}
	names := func(after string) []string {
		_, rest, found := strings.Cut(message, after)
		if !found {
			return nil
		}
		rest, _, _ = strings.Cut(rest, "]")
		var list []string
		for _, m := range quotedName.FindAllStringSubmatch(rest, -1) {
			list = append(list, m[1])
		}
		return list
	}
	add("missing", names("missing properties: ["))
	add("unexpected", names("additional properties ["))
	var invalid []string
	for _, m := range propertyPath.FindAllStringSubmatch(message, -1) {
		invalid = append(invalid, m[1])
	}
	add("invalid", invalid)
	return out
}

// AssessmentCorrection never quotes values from the request or the profile.
func AssessmentCorrection(field string) Object {
	msg := "Controlla " + field + ". Ripeti la richiesta copiando i riferimenti dalla proposta più recente, senza modificarli."
	if field == "target.path" {
		msg = "Il percorso in target.path non corrisponde alla proposta. Ripeti la richiesta copiando i riferimenti del percorso senza aggiungere @ e la revisione. Per una proposta pubblicata, indica la revisione in candidate.termRef."
	}
	return Block(analysis.ErrInvalid.Error(), analysis.TableAssess, msg)
}

// Correction asks the agent to correct its own request to tool. It names the
// arguments, never their values, and never involves a person.
func Correction(code, tool string, problems Object) Object {
	text := func(kind string) string {
		list, _ := problems[kind].([]string)
		if list == nil {
			for _, v := range anySlice(problems[kind]) {
				if name, ok := v.(string); ok && argumentName.MatchString(name) {
					list = append(list, name)
				}
			}
		}
		return strings.Join(list, ", ")
	}
	parts := []messagePart{need("La richiesta a " + tool + " non è nella forma ammessa.")}
	if names := text("missing"); names != "" {
		parts = append(parts, extra("Manca: "+names+"."))
	}
	if names := text("invalid"); names != "" {
		parts = append(parts, extra("Non valido: "+names+"."))
	}
	if names := text("unexpected"); names != "" {
		parts = append(parts, extra("Non ammesso: "+names+"."))
	}
	parts = append(parts, need("Correggi gli argomenti con le forme in allowedForms e ripeti la chiamata."))
	return Block(code, tool, fitMessage(messageMax, parts...))
}

func anySlice(v any) []any {
	list, _ := v.([]any)
	return list
}

// correctionRetry lets a correction name the same tool without arguments:
// the agent changes them, so the request cannot repeat itself.
func correctionRetry(next Object) bool {
	reason, _ := next["reasonCode"].(string)
	class, _, _ := ClassifyFailure(reason)
	return next["action"] == "BLOCKED" && next["actor"] == "AGENT" && class == FailureCorrect
}

// failureRoute says how to replace the continuation of a rule. A repair
// always reaches the operator, described. A correction replaces a stop for
// the operator; other stops keep the rule of their code.
func failureRoute(code string, next Object) FailureClass {
	class, _, _ := ClassifyFailure(code)
	switch {
	case class == FailureRepair:
		return class
	case class == FailureCorrect && next["action"] == "BLOCKED" && next["actor"] == "OPERATOR":
		return class
	}
	return ""
}
