package codelistv2

import (
	"encoding/json"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/GioNob/ouf-mcp-server/internal/strictjson"
	"github.com/google/jsonschema-go/jsonschema"
)

// Local projection of the owner exchange proposal and its referenced
// profile definitions. Go regexp spells the control range with hex escapes.
const proposalSchema = `{
  "type": "object",
  "additionalProperties": false,
  "required": [
    "contract",
    "field",
    "target",
    "validity",
    "labelPolicy",
    "fields",
    "ignoreEmpty"
  ],
  "properties": {
    "contract": {
      "const": "ouf.codelist.proposal.v2"
    },
    "field": {
      "$ref": "#/$defs/field"
    },
    "target": {
      "$ref": "#/$defs/target"
    },
    "validity": {
      "$ref": "#/$defs/validity"
    },
    "labelPolicy": {
      "$ref": "#/$defs/labelPolicy"
    },
    "fields": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": [
          "field",
          "placeholders"
        ],
        "properties": {
          "field": {
            "$ref": "#/$defs/field"
          },
          "placeholders": {
            "type": "array",
            "items": {
              "$ref": "#/$defs/text"
            },
            "minItems": 0,
            "maxItems": 256,
            "uniqueItems": true
          }
        }
      },
      "minItems": 1,
      "maxItems": 32,
      "uniqueItems": true
    },
    "ignoreEmpty": {
      "type": "array",
      "items": {
        "$ref": "#/$defs/field"
      },
      "minItems": 0,
      "maxItems": 32,
      "uniqueItems": true
    }
  },
  "$defs": {
    "field": {
      "type": "string",
      "minLength": 1,
      "maxLength": 256
    },
    "text": {
      "type": "string",
      "minLength": 1,
      "maxLength": 4096
    },
    "iri": {
      "type": "string",
      "minLength": 1,
      "maxLength": 4096,
      "pattern": "^[A-Za-z][A-Za-z0-9+.-]*:[^\\s<>\"{}|\\\\^\u0060\\x00-\\x1f]+$"
    },
    "target": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "node",
        "propertyIri",
        "rangeIri",
        "schemeIri",
        "branchIri",
        "level"
      ],
      "properties": {
        "node": {
          "$ref": "#/$defs/field"
        },
        "propertyIri": {
          "$ref": "#/$defs/iri"
        },
        "rangeIri": {
          "$ref": "#/$defs/iri"
        },
        "schemeIri": {
          "$ref": "#/$defs/iri"
        },
        "branchIri": {
          "oneOf": [
            {
              "$ref": "#/$defs/iri"
            },
            {
              "type": "null"
            }
          ]
        },
        "level": {
          "oneOf": [
            {
              "$ref": "#/$defs/text"
            },
            {
              "type": "null"
            }
          ]
        }
      }
    },
    "date": {
      "type": "string",
      "minLength": 1,
      "maxLength": 4096,
      "pattern": "^[0-9]{4}-[0-9]{2}-[0-9]{2}$"
    },
    "language": {
      "type": "string",
      "minLength": 1,
      "maxLength": 4096,
      "pattern": "^[a-z]{1,8}(?:-[a-z0-9]{1,8})*$"
    },
    "labelPolicy": {
      "type": "object",
      "additionalProperties": false,
      "required": [
        "languages",
        "kinds"
      ],
      "properties": {
        "languages": {
          "type": "array",
          "items": {
            "oneOf": [
              {
                "$ref": "#/$defs/language"
              },
              {
                "type": "null"
              }
            ]
          },
          "minItems": 1,
          "maxItems": 256,
          "uniqueItems": true
        },
        "kinds": {
          "type": "array",
          "items": {
            "enum": [
              "PREF",
              "ALT"
            ]
          },
          "minItems": 1,
          "maxItems": 2,
          "uniqueItems": true
        }
      }
    },
    "validity": {
      "oneOf": [
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "clock",
            "field",
            "requireInterval",
            "from",
            "until"
          ],
          "properties": {
            "clock": {
              "const": "FIELD_DATE"
            },
            "field": {
              "$ref": "#/$defs/field"
            },
            "requireInterval": {
              "type": "boolean"
            },
            "from": {
              "oneOf": [
                {
                  "$ref": "#/$defs/date"
                },
                {
                  "type": "null"
                }
              ]
            },
            "until": {
              "oneOf": [
                {
                  "$ref": "#/$defs/date"
                },
                {
                  "type": "null"
                }
              ]
            }
          }
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "clock",
            "date",
            "requireInterval",
            "from",
            "until"
          ],
          "properties": {
            "clock": {
              "const": "FIXED_DATE"
            },
            "date": {
              "$ref": "#/$defs/date"
            },
            "requireInterval": {
              "type": "boolean"
            },
            "from": {
              "oneOf": [
                {
                  "$ref": "#/$defs/date"
                },
                {
                  "type": "null"
                }
              ]
            },
            "until": {
              "oneOf": [
                {
                  "$ref": "#/$defs/date"
                },
                {
                  "type": "null"
                }
              ]
            }
          }
        },
        {
          "type": "object",
          "additionalProperties": false,
          "required": [
            "clock",
            "sourceCurrent",
            "observedDate",
            "requireInterval",
            "from",
            "until"
          ],
          "properties": {
            "clock": {
              "const": "OBSERVATION_DATE"
            },
            "sourceCurrent": {
              "const": true
            },
            "observedDate": {
              "$ref": "#/$defs/date"
            },
            "requireInterval": {
              "type": "boolean"
            },
            "from": {
              "oneOf": [
                {
                  "$ref": "#/$defs/date"
                },
                {
                  "type": "null"
                }
              ]
            },
            "until": {
              "oneOf": [
                {
                  "$ref": "#/$defs/date"
                },
                {
                  "type": "null"
                }
              ]
            }
          }
        }
      ]
    }
  }
}`

const ProposalV3 = "ouf.codelist.proposal.v3"

// The v3 projection shares all proposal constraints except the discriminator.
var schema = resolveProposal(proposalSchema)
var schemaV3 = resolveProposal(strings.Replace(proposalSchema, Proposal, ProposalV3, 1))

func resolveProposal(raw string) func() (*jsonschema.Resolved, error) {
	return sync.OnceValues(func() (*jsonschema.Resolved, error) {
		var s jsonschema.Schema
		if err := json.Unmarshal([]byte(raw), &s); err != nil {
			return nil, err
		}
		return s.Resolve(nil)
	})
}

type Document struct {
	Contract, Field string
	Target          struct{ Node, PropertyIri, RangeIri, SchemeIri string }
	Fields          []struct {
		Field        string
		Placeholders []string
	}
	Validity    struct{ Clock, Field, Date, ObservedDate, From, Until string }
	IgnoreEmpty []string
}

// Validate both the closed shape and the cross-field constraints.
func ReadProposal(raw []byte) (Document, []string, bool) {
	var d Document
	var obj map[string]any
	if !strictjson.Valid(raw) || json.Unmarshal(raw, &obj) != nil {
		return d, nil, false
	}
	resolve := schema
	if obj["contract"] == ProposalV3 {
		resolve = schemaV3
	}
	s, err := resolve()
	if err != nil || s.Validate(obj) != nil || json.Unmarshal(raw, &d) != nil || d.Target.Node == "dataset" || d.Fields[0].Field != d.Field {
		return d, nil, false
	}
	seen := map[string]bool{}
	deps := []string{}
	for i, f := range d.Fields {
		if seen[f.Field] {
			return d, nil, false
		}
		seen[f.Field] = true
		if i > 0 {
			deps = append(deps, f.Field)
		}
	}
	for _, name := range d.IgnoreEmpty {
		if !slices.Contains(deps, name) {
			return d, nil, false
		}
	}
	v := d.Validity
	if v.Field != "" {
		if seen[v.Field] {
			return d, nil, false
		}
		deps = append(deps, v.Field)
	}
	for _, date := range []string{v.Date, v.ObservedDate, v.From, v.Until} {
		if date != "" {
			if _, err := time.Parse(time.DateOnly, date); err != nil {
				return d, nil, false
			}
		}
	}
	return d, deps, v.Until == "" || v.From < v.Until
}
