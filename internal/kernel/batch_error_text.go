package kernel

import (
	"encoding/json"
	"maps"
	"regexp"
	"slices"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
)

// Messages quote column names and header-derived search terms. Match up to
// the last closing quote, since a name may contain one.
var quotedFileText = regexp.MustCompile(`(?s)«.*»|“.*”|".*"`)

// Only references and selectors issued by the server reach the text. A
// csvPlan or a search intent can carry headers and cell values.
var errorTextArguments = []string{"analysisId", "batchId", "expectedRevision", "commandKey", "view", "mode", "cursor", "offset", "ordinal", "rowAction", "waitRef"}

type errorTextStep struct {
	Action           string          `json:"action"`
	Tool             string          `json:"tool,omitempty"`
	UserMessage      string          `json:"userMessage,omitempty"`
	PollAfterSeconds any             `json:"pollAfterSeconds,omitempty"`
	Arguments        nextstep.Object `json:"arguments,omitempty"`
	ArgumentsOmitted []string        `json:"argumentsOmitted,omitempty"`
	Alternatives     []errorTextStep `json:"alternatives,omitempty"`
}

type batchErrorBody struct {
	Code         string        `json:"code"`
	UserMessage  string        `json:"userMessage"`
	AllowedForms []string      `json:"allowedForms,omitempty"`
	Next         errorTextStep `json:"next"`
}

func newErrorTextStep(step nextstep.Object, arguments bool) errorTextStep {
	out := errorTextStep{}
	out.Action, _ = step["action"].(string)
	out.Tool, _ = step["tool"].(string)
	out.PollAfterSeconds = step["pollAfterSeconds"]
	message, _ := step["userMessage"].(string)
	out.UserMessage = quotedFileText.ReplaceAllString(message, "«…»")
	args, _ := step["arguments"].(nextstep.Object)
	for name, value := range args {
		if choice, ok := value.(nextstep.Object); ok && name == "rowClassChoice" {
			choice = maps.Clone(choice)
			maps.DeleteFunc(choice, func(key string, _ any) bool { return key != "action" && key != "classRef" })
			value = choice
		} else if !slices.Contains(errorTextArguments, name) {
			out.ArgumentsOmitted = append(out.ArgumentsOmitted, name)
			continue
		}
		if arguments {
			if out.Arguments == nil {
				out.Arguments = nextstep.Object{}
			}
			out.Arguments[name] = value
		}
	}
	slices.Sort(out.ArgumentsOmitted)
	options, _ := step["alternatives"].([]any)
	for _, option := range options {
		if option, ok := option.(nextstep.Object); ok {
			out.Alternatives = append(out.Alternatives, newErrorTextStep(option, arguments))
		}
	}
	return out
}

// batchErrorText makes a failed call actionable for clients that show only
// content[].text. It gives up details, never the code, to respect the limit.
func batchErrorText(body nextstep.Object, fits func(string) bool) string {
	raw, err := json.Marshal(body)
	var plain struct {
		Code         string
		AllowedForms []string
		Next         nextstep.Object
	}
	if err != nil || json.Unmarshal(raw, &plain) != nil || plain.Next == nil {
		return batchResultText
	}
	if plain.Code == "" {
		plain.Code, _ = plain.Next["reasonCode"].(string)
	}
	for detail := 3; detail >= 0; detail-- {
		out := batchErrorBody{Code: plain.Code, Next: newErrorTextStep(plain.Next, detail == 3)}
		out.UserMessage, out.Next.UserMessage = out.Next.UserMessage, ""
		if detail >= 2 {
			out.AllowedForms = plain.AllowedForms
		}
		if detail == 0 {
			out.Next.Alternatives = nil
		}
		if text, err := json.Marshal(out); err == nil && fits(string(text)) {
			return string(text)
		}
	}
	return batchResultText
}
