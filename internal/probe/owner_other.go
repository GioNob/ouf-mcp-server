//go:build !linux

package probe

import "os"

// The production service is Linux. Non-Linux tests exercise persistence
// and restart semantics without assuming a Unix stat layout.
func owned(os.FileInfo) bool { return true }
