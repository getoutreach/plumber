// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file contains tests for FQN conversion, parsing, and round-trip correctness.

package astx

import (
	"fmt"
	"go/types"
	"testing"

	"gotest.tools/v3/assert"
)

// helpers to build types.Type values without loading real packages

var (
	pkgUUID = types.NewPackage("github.com/google/uuid", "uuid")
	pkgHTTP = types.NewPackage("net/http", "http")
	pkgFoo  = types.NewPackage("github.com/example/foo", "foo")

	typeUUID = namedType(pkgUUID, "UUID", types.Typ[types.Uint8])
	typeDir  = namedType(pkgHTTP, "Dir", types.Typ[types.String])
	typeBar  = namedType(pkgFoo, "Bar", types.Typ[types.Int])
)

func namedType(pkg *types.Package, name string, underlying types.Type) *types.Named {
	obj := types.NewTypeName(0, pkg, name, nil)
	return types.NewNamed(obj, underlying, nil)
}

// genericType creates a generic named type with the given type parameters and
// instantiates it with the provided type arguments.
func genericType(pkg *types.Package, name string, underlying types.Type, tparamNames []string, targs []types.Type) *types.Named {
	obj := types.NewTypeName(0, pkg, name, nil)
	named := types.NewNamed(obj, underlying, nil)

	// Create type parameter list.
	tparams := make([]*types.TypeParam, len(tparamNames))
	for i, n := range tparamNames {
		tp := types.NewTypeName(0, nil, n, nil)
		tparams[i] = types.NewTypeParam(tp, types.NewInterfaceType(nil, nil))
	}
	named.SetTypeParams(tparams)

	// Instantiate with the given type arguments.
	inst, err := types.Instantiate(nil, named, targs, false)
	if err != nil {
		panic(fmt.Sprintf("genericType: Instantiate failed: %v", err))
	}
	return inst.(*types.Named)
}

func TestFQNFromGoType(t *testing.T) {
	tests := []struct {
		name     string
		typ      types.Type
		expected string
	}{
		{
			name:     "basic int",
			typ:      types.Typ[types.Int],
			expected: "int",
		},
		{
			name:     "basic string",
			typ:      types.Typ[types.String],
			expected: "string",
		},
		{
			name:     "named type with package",
			typ:      typeUUID,
			expected: `"github.com/google/uuid".UUID`,
		},
		{
			name:     "pointer to named type",
			typ:      types.NewPointer(typeUUID),
			expected: `*"github.com/google/uuid".UUID`,
		},
		{
			name:     "slice of named type",
			typ:      types.NewSlice(typeDir),
			expected: `[]"net/http".Dir`,
		},
		{
			name:     "pointer to slice of named type",
			typ:      types.NewPointer(types.NewSlice(typeDir)),
			expected: `*[]"net/http".Dir`,
		},
		{
			name:     "array of basic type",
			typ:      types.NewArray(types.Typ[types.Byte], 16),
			expected: `[16]uint8`,
		},
		{
			name:     "map of named types",
			typ:      types.NewMap(typeBar, typeUUID),
			expected: `map["github.com/example/foo".Bar]"github.com/google/uuid".UUID`,
		},
		{
			name:     "pointer to basic type",
			typ:      types.NewPointer(types.Typ[types.Bool]),
			expected: `*bool`,
		},
		{
			name:     "slice of basic type",
			typ:      types.NewSlice(types.Typ[types.String]),
			expected: `[]string`,
		},
		{
			name:     "bidirectional chan",
			typ:      types.NewChan(types.SendRecv, types.Typ[types.Int]),
			expected: `chan int`,
		},
		{
			name:     "send-only chan",
			typ:      types.NewChan(types.SendOnly, types.Typ[types.Int]),
			expected: `chan<- int`,
		},
		{
			name:     "recv-only chan",
			typ:      types.NewChan(types.RecvOnly, types.Typ[types.Int]),
			expected: `<-chan int`,
		},
		{
			name:     "generic type with single basic type arg",
			typ:      genericType(pkgFoo, "Container", types.Typ[types.Int], []string{"T"}, []types.Type{types.Typ[types.String]}),
			expected: `"github.com/example/foo".Container[string]`,
		},
		{
			name: "generic type with multiple type args",
			typ: genericType(pkgFoo, "Pair",
				types.Typ[types.Int], []string{"K", "V"}, []types.Type{types.Typ[types.String], types.Typ[types.Int]}),
			expected: `"github.com/example/foo".Pair[string, int]`,
		},
		{
			name:     "generic type with named type arg",
			typ:      genericType(pkgFoo, "Wrapper", types.Typ[types.Int], []string{"T"}, []types.Type{typeUUID}),
			expected: `"github.com/example/foo".Wrapper["github.com/google/uuid".UUID]`,
		},
		{
			name:     "pointer to generic type",
			typ:      types.NewPointer(genericType(pkgFoo, "List", types.Typ[types.Int], []string{"T"}, []types.Type{types.Typ[types.String]})),
			expected: `*"github.com/example/foo".List[string]`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := FQNFromGoType(tt.typ).String()
			assert.Equal(t, tt.expected, got)
		})
	}
}

func TestParseFQN(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"basic int", "int"},
		{"basic string", "string"},
		{"basic bool", "bool"},
		{"named type with package", `"github.com/google/uuid".UUID`},
		{"pointer to named type", `*"github.com/google/uuid".UUID`},
		{"slice of named type", `[]"net/http".Dir`},
		{"pointer to slice of named type", `*[]"net/http".Dir`},
		{"array of basic type", `[16]uint8`},
		{"map of named types", `map["github.com/example/foo".Bar]"github.com/google/uuid".UUID`},
		{"map of basic types", `map[string]int`},
		{"nested map", `map[string]map[string]int`},
		{"pointer to basic type", `*bool`},
		{"slice of basic type", `[]string`},
		{"bidirectional chan", `chan int`},
		{"send-only chan", `chan<- int`},
		{"recv-only chan", `<-chan int`},
		{"generic type", `"github.com/getoutreach/plumber/example/contract".Filtrable["github.com/getoutreach/plumber/example/contract".Name]`},
		{"bare generic single arg", `MyType[string]`},
		{"bare generic multiple args", `MyType[string, int]`},
		{"bare generic with named arg", `Container["github.com/google/uuid".UUID]`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fqn, err := ParseFQN(tt.input)
			assert.NilError(t, err)
			assert.Equal(t, tt.input, fqn.String())
		})
	}
}

func TestCraftFQN(t *testing.T) {
	tests := []struct {
		name   string
		pkg    string
		tp     string
		output string
	}{
		{"plain named type", "github.com/google/uuid", "UUID", `"github.com/google/uuid".UUID`},
		{"pointer to named type", "github.com/google/uuid", "*UUID", `*"github.com/google/uuid".UUID`},
		{"slice of named type", "net/http", "[]Dir", `[]"net/http".Dir`},
		{"slice of named type, ptr", "net/http", "*Dir", `*"net/http".Dir`},
		{"pointer to slice of named type", "net/http", "*[]Dir", `*[]"net/http".Dir`},
		{"generic type", "net/http", "Dir[string]", `"net/http".Dir[string]`},
		{"generic type, ptr", "net/http", "*Dir[string]", `*"net/http".Dir[string]`},
		{"generic type, plumber any", "net/http", "*Dir[\"plumber\".Any]", `*"net/http".Dir["plumber".Any]`},
		{"map of named types", "github.com/example/foo", "map[string]Bar", `map[string]"github.com/example/foo".Bar`},
		{"chan of named type", "github.com/google/uuid", "chan UUID", `chan "github.com/google/uuid".UUID`},
		{"send chan of named type", "github.com/google/uuid", "chan<- UUID", `chan<- "github.com/google/uuid".UUID`},
		{"recv chan of named type", "github.com/google/uuid", "<-chan UUID", `<-chan "github.com/google/uuid".UUID`},
		{"basic type with no pkg", "", "int", `int`},
		{"pointer to basic type with no pkg", "", "*string", `*string`},
		{"already qualified type", "", `*"github.com/google/uuid".UUID`, `*"github.com/google/uuid".UUID`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fqn, err := CraftFQN(tt.pkg, tt.tp)
			assert.NilError(t, err)
			assert.Equal(t, tt.output, fqn.String())
		})
	}
}

func TestParseFQNRoundTrip(t *testing.T) {
	testTypes := []struct {
		name string
		typ  types.Type
	}{
		{"basic int", types.Typ[types.Int]},
		{"named uuid", typeUUID},
		{"pointer to named", types.NewPointer(typeUUID)},
		{"slice of named", types.NewSlice(typeDir)},
		{"pointer to slice", types.NewPointer(types.NewSlice(typeDir))},
		{"array", types.NewArray(types.Typ[types.Byte], 16)},
		{"map", types.NewMap(typeBar, typeUUID)},
		{"send chan", types.NewChan(types.SendOnly, types.Typ[types.Int])},
		{"recv chan", types.NewChan(types.RecvOnly, types.Typ[types.Int])},
	}

	for _, tt := range testTypes {
		t.Run(tt.name, func(t *testing.T) {
			original := FQNFromGoType(tt.typ).String()
			parsed, err := ParseFQN(original)
			assert.NilError(t, err)
			assert.Equal(t, original, parsed.String())
		})
	}
}

func TestParseFQNError(t *testing.T) {
	tests := []struct {
		name  string
		input string
	}{
		{"lone star", "*"},
		{"unterminated pkg path", `"github.com/foo`},
		{"pkg path without type name", `"github.com/foo".`},
		{"empty", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := ParseFQN(tt.input)
			assert.ErrorContains(t, err, "")
		})
	}
}

func TestFQNWalkPackages(t *testing.T) {
	t.Run("replaces named type", func(t *testing.T) {
		fqn := FQNFromGoType(typeUUID)
		// "github.com/google/uuid".UUID  →  MyUUID
		fqn.WalkPackages(func(pkgPath, typeName string) (string, bool) {
			assert.Equal(t, "github.com/google/uuid", pkgPath)
			assert.Equal(t, "UUID", typeName)
			return "MyUUID", true
		})
		assert.Equal(t, "MyUUID.UUID", fqn.String())
	})

	t.Run("replaces generic type", func(t *testing.T) {
		fqn, err := ParseFQN(`"github.com/getoutreach/blueprint/pkg/blueprint/database/filter".String[string]`)
		assert.NilError(t, err)

		fqn.WalkPackages(func(pkgPath, typeName string) (string, bool) {
			assert.Equal(t, "github.com/getoutreach/blueprint/pkg/blueprint/database/filter", pkgPath)
			assert.Equal(t, "String", typeName)
			return "MyString", true
		})
		assert.Equal(t, `MyString.String[string]`, fqn.String())
	})

	t.Run("its properly quoted", func(t *testing.T) {
		fqn, err := ParseFQN(`"github.com/getoutreach/blueprint/pkg/blueprint/database/filter".String[string]`)
		assert.NilError(t, err)
		assert.Equal(t, `"github.com/getoutreach/blueprint/pkg/blueprint/database/filter".String[string]`, fqn.String())

		fqn.TranslateModules(func(pkgPath, typeName string) (string, bool) {
			assert.Equal(t, "github.com/getoutreach/blueprint/pkg/blueprint/database/filter", pkgPath)
			assert.Equal(t, "String", typeName)
			return "MyString", true
		})
		assert.Equal(t, `"MyString".String[string]`, fqn.String())
	})

	t.Run("replaces named type inside pointer", func(t *testing.T) {
		fqn := FQNFromGoType(types.NewPointer(typeUUID))
		fqn.WalkPackages(func(_, _ string) (string, bool) { return "X", true })
		assert.Equal(t, "*X.UUID", fqn.String())
	})

	t.Run("replaces named type inside slice", func(t *testing.T) {
		fqn := FQNFromGoType(types.NewSlice(typeDir))
		fqn.WalkPackages(func(pkgPath, typeName string) (string, bool) {
			assert.Equal(t, "net/http", pkgPath)
			assert.Equal(t, "Dir", typeName)
			return "MyDir", true
		})
		assert.Equal(t, "[]MyDir.Dir", fqn.String())
	})

	t.Run("replaces both key and value in map", func(t *testing.T) {
		fqn := FQNFromGoType(types.NewMap(typeBar, typeUUID))
		calls := map[string]string{}
		fqn.WalkPackages(func(pkgPath, typeName string) (string, bool) {
			calls[pkgPath] = typeName
			return "", true
		})
		assert.Equal(t, 2, len(calls))
		assert.Equal(t, "map[Bar]UUID", fqn.String())
	})

	t.Run("replaces named type inside chan", func(t *testing.T) {
		fqn := FQNFromGoType(types.NewChan(types.SendOnly, typeUUID))
		fqn.WalkPackages(func(_, _ string) (string, bool) { return "T", true })
		assert.Equal(t, "chan<- T.UUID", fqn.String())
	})

	t.Run("nil return leaves node unchanged", func(t *testing.T) {
		fqn := FQNFromGoType(typeUUID)
		original := fqn.String()
		fqn.WalkPackages(func(_, _ string) (string, bool) { return "", false })
		assert.Equal(t, original, fqn.String())
	})

	t.Run("skips basic type with no remote package", func(t *testing.T) {
		fqn := FQNFromGoType(types.Typ[types.Int])
		called := false
		fqn.WalkPackages(func(_, _ string) (string, bool) { called = true; return "", false })
		assert.Equal(t, false, called)
		assert.Equal(t, "int", fqn.String())
	})
}

func TestFQNMask(t *testing.T) {
	t.Run("masks qualified type", func(t *testing.T) {
		fqn, err := ParseFQN(`"github.com/org/repo".Type`)
		assert.NilError(t, err)

		masked := fqn.Mask("%s_Filter")
		assert.Equal(t, `"github.com/org/repo".Type_Filter`, masked.String())
		// Receiver should not be mutated.
		assert.Equal(t, `"github.com/org/repo".Type`, fqn.String())
	})

	t.Run("masks package-less identifier", func(t *testing.T) {
		fqn, err := ParseFQN("LocalType")
		assert.NilError(t, err)

		masked := fqn.Mask("%s_Filter")
		assert.Equal(t, "LocalType_Filter", masked.String())
		assert.Equal(t, "LocalType", fqn.String())
	})

	t.Run("preserves pointer wrapper", func(t *testing.T) {
		fqn, err := ParseFQN(`*"github.com/org/repo".Type`)
		assert.NilError(t, err)

		masked := fqn.Mask("%s_Filter")
		assert.Equal(t, `*"github.com/org/repo".Type_Filter`, masked.String())
	})

	t.Run("preserves slice wrapper", func(t *testing.T) {
		fqn, err := ParseFQN(`[]"github.com/org/repo".Type`)
		assert.NilError(t, err)

		masked := fqn.Mask("%s_Filter")
		assert.Equal(t, `[]"github.com/org/repo".Type_Filter`, masked.String())
	})

	t.Run("preserves chan wrapper", func(t *testing.T) {
		fqn, err := ParseFQN(`chan "github.com/org/repo".Type`)
		assert.NilError(t, err)

		masked := fqn.Mask("%s_Filter")
		assert.Equal(t, `chan "github.com/org/repo".Type_Filter`, masked.String())
	})

	t.Run("masks only base of generic instantiation", func(t *testing.T) {
		fqn, err := ParseFQN(`"github.com/org/repo".Type[int]`)
		assert.NilError(t, err)

		masked := fqn.Mask("%s_Filter")
		assert.Equal(t, `"github.com/org/repo".Type_Filter[int]`, masked.String())
	})

	t.Run("custom mask format", func(t *testing.T) {
		fqn, err := ParseFQN(`"github.com/org/repo".Type`)
		assert.NilError(t, err)

		masked := fqn.Mask("New%sBuilder")
		assert.Equal(t, `"github.com/org/repo".NewTypeBuilder`, masked.String())
	})

	t.Run("nil receiver is safe", func(t *testing.T) {
		var fqn *FQN
		assert.Equal(t, (*FQN)(nil), fqn.Mask("%s_Filter"))
	})
}

func TestParseRelativeFQN(t *testing.T) {
	t.Run("RelativePath", func(t *testing.T) {
		fqn, err := ParseRelativeFQN("github.com/example/baz/foo", `"../bar".Type`)
		assert.NilError(t, err)
		assert.Equal(t, `"github.com/example/baz/bar".Type`, fqn.String())
	})

	t.Run("AbsolutePath", func(t *testing.T) {
		fqn, err := ParseRelativeFQN("github.com/example/baz/foo", `"github.com/example/xx/yy".Type`)
		assert.NilError(t, err)
		assert.Equal(t, `"github.com/example/xx/yy".Type`, fqn.String())
	})
}

func TestFQNInstanceOf(t *testing.T) {
	mustParse := func(s string) *FQN {
		fqn, err := ParseFQN(s)
		if err != nil {
			t.Fatalf("ParseFQN(%q) failed: %v", s, err)
		}
		return fqn
	}

	tests := []struct {
		name     string
		fqn      string
		pattern  string
		expected bool
	}{
		{
			name:     "exact match bare ident",
			fqn:      "string",
			pattern:  "string",
			expected: true,
		},
		{
			name:     "exact match qualified type",
			fqn:      `"github.com/google/uuid".UUID`,
			pattern:  `"github.com/google/uuid".UUID`,
			expected: true,
		},
		{
			name:     "bare ident mismatch",
			fqn:      "string",
			pattern:  "int",
			expected: false,
		},
		{
			name:     "bare generic with wildcard single arg",
			fqn:      `String[string]`,
			pattern:  `String["plumber".Any]`,
			expected: true,
		},
		{
			name:     "bare generic exact match",
			fqn:      `String[string]`,
			pattern:  `String[string]`,
			expected: true,
		},
		{
			name:     "bare generic type arg mismatch",
			fqn:      `String[string]`,
			pattern:  `String[int]`,
			expected: false,
		},
		{
			name:     "bare generic base name mismatch",
			fqn:      `String[string]`,
			pattern:  `Foo["plumber".Any]`,
			expected: false,
		},
		{
			name:     "qualified generic with wildcard",
			fqn:      `"github.com/example/foo".Container[string]`,
			pattern:  `"github.com/example/foo".Container["plumber".Any]`,
			expected: true,
		},
		{
			name:     "qualified generic with named type arg and wildcard",
			fqn:      `"github.com/example/foo".Container["github.com/google/uuid".UUID]`,
			pattern:  `"github.com/example/foo".Container["plumber".Any]`,
			expected: true,
		},
		{
			name:     "multi arg generic all wildcards",
			fqn:      `"pkg".Pair[string, int]`,
			pattern:  `"pkg".Pair["plumber".Any, "plumber".Any]`,
			expected: true,
		},
		{
			name:     "multi arg generic partial wildcard",
			fqn:      `"pkg".Pair[string, int]`,
			pattern:  `"pkg".Pair[string, "plumber".Any]`,
			expected: true,
		},
		{
			name:     "multi arg generic partial wildcard mismatch",
			fqn:      `"pkg".Pair[string, int]`,
			pattern:  `"pkg".Pair[int, "plumber".Any]`,
			expected: false,
		},
		{
			name:     "multi arg arity mismatch",
			fqn:      `"pkg".Pair[string, int]`,
			pattern:  `"pkg".Pair["plumber".Any]`,
			expected: false,
		},
		{
			name:     "pointer to generic with wildcard",
			fqn:      `*String[string]`,
			pattern:  `*String["plumber".Any]`,
			expected: true,
		},
		{
			name:     "slice of generic with wildcard",
			fqn:      `[]String[string]`,
			pattern:  `[]String["plumber".Any]`,
			expected: true,
		},
		{
			name:     "map with wildcard value type",
			fqn:      `map[string]"pkg".Container[int]`,
			pattern:  `map[string]"pkg".Container["plumber".Any]`,
			expected: true,
		},
		{
			name:     "non-generic does not match generic pattern",
			fqn:      `String`,
			pattern:  `String["plumber".Any]`,
			expected: false,
		},
		{
			name:     "generic does not match non-generic pattern",
			fqn:      `String[string]`,
			pattern:  `String`,
			expected: false,
		},
		{
			name:     "interface matches interface",
			fqn:      `interface{}`,
			pattern:  `interface{}`,
			expected: true,
		},
		{
			name:     "nested generic with wildcard",
			fqn:      `"pkg".Outer["pkg".Inner[string]]`,
			pattern:  `"pkg".Outer["plumber".Any]`,
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			f := mustParse(tt.fqn)
			pattern := mustParse(tt.pattern)
			got := f.InstanceOf(pattern)
			assert.Equal(t, tt.expected, got, "FQN(%q).InstanceOf(%q)", tt.fqn, tt.pattern)
		})
	}
}

func TestFQNWrap(t *testing.T) {
	tests := []struct {
		wrapper string
		wrapped string
		want    string
	}{
		{`"github.com/example/foo".Box`, `string`, `"github.com/example/foo".Box[string]`},
		{`*"github.com/example/foo".Box`, `string`, `*"github.com/example/foo".Box[string]`},
		{`*"github.com/example/foo".Box`, `"github.com/google/uuid".UUID`, `*"github.com/example/foo".Box["github.com/google/uuid".UUID]`},
	}
	for _, tt := range tests {
		t.Run(tt.wrapper+"/"+tt.wrapped, func(t *testing.T) {
			wrapper, err := ParseFQN(tt.wrapper)
			assert.NilError(t, err)
			wrapped, err := ParseFQN(tt.wrapped)
			assert.NilError(t, err)
			assert.Equal(t, wrapper.Wrap(wrapped).String(), tt.want)
		})
	}
}
