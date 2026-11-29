package kernel

import (
	_ "embed"
	"encoding/json"
	"sync"

	"github.com/GioNob/ouf-mcp-server/internal/nextstep"
	"github.com/google/jsonschema-go/jsonschema"
)

//go:embed source_api_output.json
var sourceAPIOutputJSON []byte

var sourceAPIOutput = sync.OnceValue(func() *jsonschema.Resolved {
	var s jsonschema.Schema
	if err := json.Unmarshal(sourceAPIOutputJSON, &s); err != nil {
		panic(err)
	}
	resolved, err := s.Resolve(nil)
	if err != nil {
		panic(err)
	}
	return resolved
})

func validSourceAPIOutput(tool string, unit bool, owner nextstep.Object) bool {
	shape := "registration"
	switch {
	case unit:
		shape = "unit"
	case tool == "source.api.collections.read":
		shape = "collections"
	case tool == "source.api.bindings.read":
		shape = "bindings"
	}
	return sourceAPIOutput().Validate(nextstep.Object{shape: owner}) == nil
}

const extractionFields = "mode pageSize pollInterval lookback clockMargin revisionFrom maxInFlightPages massDeletionGuard reconcileEvery"

func apiPrepareFields(value any) nextstep.Object {
	args := unitFields(value, "bindingRef collection sourceId name owner extraction")
	original, ok := value.(nextstep.Object)
	if !ok || len(args) != len(original) {
		return nil
	}
	if raw, ok := args["extraction"]; ok {
		x := unitFields(raw, extractionFields)
		all, ok := raw.(nextstep.Object)
		if !ok || len(x) != len(all) {
			return nil
		}
		args["extraction"] = x
	}
	return args
}

// Project only the catalog, registration and readiness fields used by the
// public contract. Owner-provided next blocks never enter either MCP channel.
func projectSourceAPI(tool string, owner nextstep.Object) nextstep.Object {
	if tool == "source.api.bindings.read" || tool == "source.api.collections.read" {
		field, keys := "bindings", "bindingRef title contract status"
		rootFields := "schema hasMore nextCursor"
		if tool == "source.api.collections.read" {
			field, keys = "collections", "collection title schemaVersion fieldsSha256 deltaModes defaultMode deletions maxLateness retention retainedFrom epoch bound boundSourceId"
			rootFields += " bindingRef"
		}
		out := unitFields(owner, rootFields)
		if counts := unitFields(owner["catalogue"], "total unbound"); counts != nil {
			out["catalogue"] = counts
		}
		rows, ok := owner[field].([]any)
		if !ok || len(rows) > 4 {
			return nil
		}
		items := make([]nextstep.Object, 0, len(rows))
		for _, item := range rows {
			row := unitFields(item, keys)
			if row == nil {
				return nil
			}
			if raw := item.(nextstep.Object)["prepareArguments"]; field == "collections" && raw != nil {
				args := apiPrepareFields(raw)
				if args == nil {
					return nil
				}
				row["prepareArguments"] = args
			}
			items = append(items, row)
		}
		out[field] = items
		return out
	}
	out := unitFields(owner, "schema sourceId bindingRef collection schemaVersion fieldsSha256 epoch columnCount")
	out["unitProfileRef"] = unitFields(owner["unitProfileRef"], "profileId profileVersion unitRef schemaHash")
	out["extraction"] = unitFields(owner["extraction"], extractionFields+" deletions bootstrap")
	readiness := unitFields(owner["readiness"], "status recoveryWindow rejectionScope")
	if readiness == nil {
		return nil
	}
	raw := owner["readiness"].(nextstep.Object)
	findings := []nextstep.Object{}
	if list, ok := raw["findings"].([]any); ok {
		for _, item := range list {
			findings = append(findings, unitFields(item, "severity code path"))
		}
	}
	readiness["findings"] = findings
	if raw["correctedArguments"] != nil {
		readiness["correctedArguments"] = apiPrepareFields(raw["correctedArguments"])
	}
	out["readiness"] = readiness
	return out
}
