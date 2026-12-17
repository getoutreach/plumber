package acceptance_test

import (
	"path/filepath"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"gotest.tools/v3/assert"
)

// TestShapeFileTargetKeepsSharedOutput targets only beta.go (by file, and by file and
// line); alpha.go writes to the same generated.go and must not be lost from it.
func TestShapeFileTargetKeepsSharedOutput(t *testing.T) {
	for name, arg := range map[string]string{
		"file":      "sharedoutput/beta.go",
		"file:line": "sharedoutput/beta.go:9",
	} {
		t.Run(name, func(t *testing.T) {
			err := withFixture(
				&shape.Config{},
				func(ctx FixtureContext) error {
					targets, err := shape.ParseFileTargets([]string{arg})
					assert.NilError(t, err)
					assert.Equal(t, filepath.Base(targets[0].Path), "beta.go")
					err = shape.Run(ctx.ShapingContext, ctx.Cfg, targets)
					assert.NilError(t, err)
					ctx.AssertContent(t, "sharedoutput/generated.go", "sharedoutput/generated.go.golden")
					return nil
				},
				"sharedoutput/alpha.go",
				"sharedoutput/beta.go",
			)
			assert.NilError(t, err)
		})
	}
}
