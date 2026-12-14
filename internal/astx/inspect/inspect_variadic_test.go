// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests that Inspect marks the last argument of variadic functions and methods.

package inspect

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/getoutreach/plumber/query/model"
	"github.com/samber/lo"
	"gotest.tools/v3/assert"
)

func TestInspect_Variadic(t *testing.T) {
	dir, err := filepath.Abs(filepath.Join("testdata", "variadic"))
	assert.NilError(t, err)
	assert.NilError(t, os.MkdirAll(dir, 0o755))
	t.Cleanup(func() { os.RemoveAll(filepath.Join("testdata", "variadic")) })

	src := `package variadic

type Logger interface {
	Log(format string, args ...any)
	Plain(values []string)
}

func Sum(xs ...int) int { return 0 }
`
	file := filepath.Join(dir, "variadic.go")
	assert.NilError(t, os.WriteFile(file, []byte(src), 0o600))
	pkgs, err := Inspect([]string{file}, dir)
	assert.NilError(t, err)
	pkg := pkgs[0]

	flags := func(f *model.Function) []bool {
		return lo.Map(f.Args, func(v *model.Var, _ int) bool { return v.Variadic })
	}

	logger, ok := lo.Find(pkg.Types, func(tp *model.Type) bool { return tp.Name == "Logger" })
	assert.Assert(t, ok)
	methods := map[string]*model.Function{}
	for _, m := range logger.Interface.Methods {
		methods[m.Name] = m
	}
	assert.DeepEqual(t, flags(methods["Log"]), []bool{false, true})
	assert.DeepEqual(t, flags(methods["Plain"]), []bool{false})
	assert.Equal(t, methods["Log"].Args[1].Type.Spec.Kind, model.KindSlice)

	sum, ok := lo.Find(pkg.Functions, func(f *model.Function) bool { return f.Name == "Sum" })
	assert.Assert(t, ok)
	assert.DeepEqual(t, flags(sum), []bool{true})
}
