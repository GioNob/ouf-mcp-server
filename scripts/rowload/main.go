// Offline reducer for one version and one common run profile per invocation.
package main

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"github.com/GioNob/ouf-mcp-server/internal/analysis/rowload"
	"io"
	"os"
	"strings"
)

func read(name string) (rowload.Trace, error) {
	var t rowload.Trace
	file, err := os.Open(name)
	if err != nil {
		return t, err
	}
	defer file.Close()
	var r io.Reader = file
	if strings.HasSuffix(name, ".gz") {
		z, err := gzip.NewReader(file)
		if err != nil {
			return t, err
		}
		defer z.Close()
		r = z
	}
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err = d.Decode(&t); err != nil {
		return t, err
	}
	if d.Decode(new(any)) != io.EOF {
		return t, fmt.Errorf("invalid trace end")
	}
	return t, nil
}
func run() error {
	var traces []rowload.Trace
	for _, path := range os.Args[1:] {
		t, err := read(path)
		if err != nil {
			return err
		}
		traces = append(traces, t)
	}
	report, err := rowload.Reduce(traces...)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(report)
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
