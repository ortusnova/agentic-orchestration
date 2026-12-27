package openspec

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const maxStoreFileBytes int64 = 16 << 20 // 16 MiB fail-closed cap per planning store file

// ErrFileTooLarge is returned when a planning store file exceeds the maximum
// permitted byte limit.
var ErrFileTooLarge = errors.New("openspec: file exceeds maximum allowed size")

func openStoreRoot(storeRoot string) (*os.Root, error) {
	return os.OpenRoot(storeRoot)
}

func readStoreFileBounded(storeRoot, relSlash string, maxBytes int64) ([]byte, error) {
	root, err := openStoreRoot(storeRoot)
	if err != nil {
		return nil, err
	}
	defer func() { _ = root.Close() }()
	return readRootFileBounded(root, relSlash, maxBytes)
}

func readRootFileBounded(root *os.Root, relSlash string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = maxStoreFileBytes
	}
	cleanRel := strings.TrimPrefix(filepath.ToSlash(filepath.Clean(relSlash)), "./")
	if cleanRel == "" || cleanRel == "." || cleanRel == ".." ||
		strings.HasPrefix(cleanRel, "../") || strings.HasPrefix(cleanRel, "/") {
		return nil, fmt.Errorf("openspec: invalid store-relative path %q", relSlash)
	}
	f, err := root.Open(filepath.FromSlash(cleanRel))
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return nil, fmt.Errorf("openspec: %s is a directory", relSlash)
	}
	if info.Size() > maxBytes {
		return nil, fmt.Errorf("%w: %s (%d bytes > %d limit)", ErrFileTooLarge, relSlash, info.Size(), maxBytes)
	}

	data, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("%w: %s exceeds %d byte limit", ErrFileTooLarge, relSlash, maxBytes)
	}
	return data, nil
}
