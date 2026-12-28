//go:build !windows

package reprocessing

import (
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// ReadDeploymentFile has no symlink/ancestry fallback. Both files are public
// metadata in read-only mounts; no private signing key or bearer is opened.
func ReadDeploymentFile(name string) ([]byte, error) {
	if !filepath.IsAbs(name) || filepath.Clean(name) != name {
		return nil, ErrPermit
	}
	for p := filepath.Dir(name); ; p = filepath.Dir(p) {
		s, e := os.Lstat(p)
		if e != nil || !s.IsDir() || s.Mode().Perm()&0022 != 0 {
			return nil, ErrPermit
		}
		u, ok := s.Sys().(*syscall.Stat_t)
		if !ok || u.Uid != 0 {
			return nil, ErrPermit
		}
		if p == "/" {
			break
		}
	}
	fd, e := syscall.Open(name, syscall.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if e != nil {
		return nil, ErrPermit
	}
	f := os.NewFile(uintptr(fd), name)
	defer f.Close()
	before, e := f.Stat()
	if e != nil || !before.Mode().IsRegular() || before.Mode().Perm()&0022 != 0 || before.Size() < 1 || before.Size() > 65536 {
		return nil, ErrPermit
	}
	u, ok := before.Sys().(*syscall.Stat_t)
	if !ok || u.Uid != 0 || u.Nlink != 1 {
		return nil, ErrPermit
	}
	raw, e := io.ReadAll(io.LimitReader(f, 65537))
	after, e2 := f.Stat()
	path, e3 := os.Lstat(name)
	same := func(a, b os.FileInfo) bool {
		if a == nil || b == nil {
			return false
		}
		x, ok := a.Sys().(*syscall.Stat_t)
		y, ok2 := b.Sys().(*syscall.Stat_t)
		return ok && ok2 && os.SameFile(a, b) && x.Uid == y.Uid && x.Gid == y.Gid && x.Nlink == y.Nlink && x.Mode == y.Mode && x.Size == y.Size && x.Mtim == y.Mtim && x.Ctim == y.Ctim
	}
	if e != nil || e2 != nil || e3 != nil || !same(before, after) || !same(before, path) || before.Size() != int64(len(raw)) {
		return nil, ErrPermit
	}
	return raw, nil
}
