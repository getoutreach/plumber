package acceptance_test

import (
	"os"
	"os/exec"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape"
	"github.com/getoutreach/plumber/internal/command/template"
	"gotest.tools/v3/assert"
)

// forwardTemplate forwards every interface method to a wrapped implementation.
const forwardTemplate = `{{define "plumber/command/shape/interface/struct"}}
    next {{ $.Type.Name }}
{{end}}
{{define "plumber/command/shape/interface/initializer/params"}}
    next {{ $.Type.Name }},
{{end}}
{{define "plumber/command/shape/interface/initializer/body"}}
    next: next,
{{end}}
{{define "plumber/command/shape/interface/method/body"}}
    {{ with $s := extend $ "Ident"
        (printf "%s.next" $.Scope.Receiver) }}{{ template "plumber/command/shape/interface/method/forward" $s }}{{ end }}
    return
{{end}}`

// TestVariadicForward verifies that forwarding shapes keep variadic parameters
// (args ...T) in the signature and spread them in the forwarded call (args...).
func TestVariadicForward(t *testing.T) {
	cfg := &shape.Config{}
	cfg.Templates.Content = []template.ContentConfig{{Name: "forward", Content: forwardTemplate}}
	err := withFixture(
		cfg,
		func(ctx FixtureContext) error {
			assert.NilError(t, shape.Run(ctx.ShapingContext, ctx.Cfg, nil))
			ctx.AssertContent(t, "variadic/forward.go", "variadic/forward.go.golden")

			// The generated wrapper must implement the interface.
			assert.NilError(t, os.WriteFile("variadic/assert.go",
				[]byte("package variadic\n\nvar _ Logger = (*LoggerForward)(nil)\n"), 0o600))
			out, err := exec.Command("go", "vet", "./variadic/").CombinedOutput()
			assert.NilError(t, err, string(out))
			return nil
		},
		"variadic/logger.go",
	)
	assert.NilError(t, err)
}
