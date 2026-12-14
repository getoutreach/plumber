package acceptance_test

import (
	"os"
	"path"
	"strings"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

// relativeDescribeTemplate renders a new method on the context type and uses a
// plumber:scope type resolved relative to the annotated package.
const relativeDescribeTemplate = `{{define "plumber/command/shape/struct"}}
// Describe returns the worker name, owned by {{ $.Scope.Custom.Owner.Name }}.
func (w *{{ $.Type.Name }}) Describe() string {
	return w.Name
}
{{end}}`

// fixtureStructureResolver resolves structure:<name> paths to <dir>/<name> for tests.
type fixtureStructureResolver struct {
	dir, pkg string
}

func (r fixtureStructureResolver) ResolveStructurePath(p string) (string, error) {
	if name, ok := strings.CutPrefix(p, "structure:"); ok {
		return path.Join(r.dir, name), nil
	}
	return p, nil
}

func (r fixtureStructureResolver) ResolvePackagePath(p string) (string, error) {
	if name, ok := strings.CutPrefix(p, "structure:"); ok {
		return path.Join(r.pkg, name), nil
	}
	return p, nil
}

// TestContextRelativeTo verifies that plumber:context relative_to moves a relative
// plumber:output from the annotated package into the requested location (a type FQN or a
// structure path, the context type itself via relative_to=context, also per matched type
// in matcher mode): new methods land next to the context type in its own package, the
// annotated package is left untouched, and plumber:scope keeps resolving relative FQNs
// against the annotated package.
func TestContextRelativeTo(t *testing.T) {
	for _, source := range []string{"fqn.go.txt", "structure.go.txt", "context.go.txt", "matcher.go.txt"} {
		t.Run(source, func(t *testing.T) {
			cfg := &shape.Config{}
			cfg.Templates.Content = []template.ContentConfig{{Name: "worker.describe", Content: relativeDescribeTemplate}}
			cfg.Matchers = []config.MatcherConfig{{PlumberMatcher: &config.PlumberMatcherConfig{
				Name: "structs", Matches: []config.MatchRuleConfig{{Rule: "kind:struct"}},
			}}}
			err := withFixture(
				cfg,
				func(ctx FixtureContext) error {
					ctx.ShapingContext.StructurePathResolver = fixtureStructureResolver{
						dir: path.Join(ctx.ShapingContext.Module.Dir, "contextrelative"),
						pkg: path.Join(ctx.ShapingContext.Module.Path, "contextrelative"),
					}
					assert.NilError(t, os.Rename("contextrelative/model/"+source, "contextrelative/model/comments.go"))
					originalModel, err := os.ReadFile("contextrelative/model/model.go")
					assert.NilError(t, err)
					originalWorker, err := os.ReadFile("contextrelative/entity/worker.go")
					assert.NilError(t, err)

					assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))

					ctx.AssertContent(t, "contextrelative/entity/worker_describe.go", "contextrelative/worker_describe.go.golden")

					_, err = os.Stat("contextrelative/model/worker_describe.go")
					assert.Assert(t, os.IsNotExist(err), "output must not be written to the annotated package")
					afterModel, err := os.ReadFile("contextrelative/model/model.go")
					assert.NilError(t, err)
					assert.Equal(t, string(afterModel), string(originalModel))
					afterWorker, err := os.ReadFile("contextrelative/entity/worker.go")
					assert.NilError(t, err)
					assert.Equal(t, string(afterWorker), string(originalWorker))
					return nil
				},
				"contextrelative/entity/worker.go",
				"contextrelative/model/model.go",
				"contextrelative/model/"+source,
			)
			assert.NilError(t, err)
		})
	}
}
