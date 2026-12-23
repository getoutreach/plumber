// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file contains tests for ScanFiles.

package inspect

import (
	"os"
	"path/filepath"
	"sort"
	"testing"

	"gotest.tools/v3/assert"
)

func TestScanFiles(t *testing.T) {
	dir := t.TempDir()
	for _, f := range []string{"pkg/a.go", "pkg/sub/b.go", "pkg/README.md"} {
		assert.NilError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(f)), 0o755))
		assert.NilError(t, os.WriteFile(filepath.Join(dir, f), []byte("package x\n"), 0o600))
	}
	t.Chdir(dir)

	scan := func(arg string) []string {
		files, err := ScanFiles("./", []string{arg})
		assert.NilError(t, err)
		rel := make([]string, 0, len(files))
		for _, f := range files {
			r, err := filepath.Rel(dir, f)
			assert.NilError(t, err)
			rel = append(rel, r)
		}
		sort.Strings(rel)
		return rel
	}

	assert.DeepEqual(t, scan("./pkg"), []string{"pkg/a.go"})
	assert.DeepEqual(t, scan("./pkg/"), []string{"pkg/a.go"})
	assert.DeepEqual(t, scan("./pkg/..."), []string{"pkg/a.go", "pkg/sub/b.go"})
}
