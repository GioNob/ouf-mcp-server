package contracts

import (
	"encoding/json"
	"os"
	"testing"
)

func TestRowModelSchema(t *testing.T) {
	s, err := RowModelSchema()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile("ouf.row-model.v1/esempi/prima.json")
	if err != nil {
		t.Fatal(err)
	}
	var v any
	if err = json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	if err = s.Validate(v); err != nil {
		t.Fatal(err)
	}
}
