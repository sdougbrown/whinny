package cli

import (
	"fmt"
	"os"
	"path/filepath"

	"github.com/sdougbrown/whinny/internal/store"
)

// StorePath resolves the state database path: $WHINNY_DB, or
// ~/.local/share/whinny/state.db.
func StorePath(env func(string) string) (string, error) {
	if p := env("WHINNY_DB"); p != "" {
		return p, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("whinny: resolve home dir: %w", err)
	}
	return filepath.Join(home, ".local", "share", "whinny", "state.db"), nil
}

// OpenStore opens (creating the directory on demand) the state database
// at StorePath.
func OpenStore(env func(string) string) (*store.Store, error) {
	path, err := StorePath(env)
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("whinny: create store dir: %w", err)
	}
	s, err := store.Open(path)
	if err != nil {
		return nil, fmt.Errorf("whinny: open store %s: %w", path, err)
	}
	return s, nil
}
