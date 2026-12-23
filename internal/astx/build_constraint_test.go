// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file contains tests for build-constraint extraction from
// Go source content.

package astx

import (
	"reflect"
	"testing"

	"gotest.tools/v3/assert"
)

func TestPositiveBuildTags_NoDirective(t *testing.T) {
	src := []byte(`// Copyright 2026 Outreach.

package foo

func Bar() {}
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.Assert(t, tags == nil)
}

func TestPositiveBuildTags_SingleTag(t *testing.T) {
	src := []byte(`//go:build goverter

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.DeepEqual(t, tags, []string{"goverter"})
}

func TestPositiveBuildTags_AndExpression(t *testing.T) {
	src := []byte(`//go:build goverter && other

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.DeepEqual(t, tags, []string{"goverter", "other"})
}

func TestPositiveBuildTags_OrExpression(t *testing.T) {
	src := []byte(`//go:build goverter || other

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.DeepEqual(t, tags, []string{"goverter", "other"})
}

func TestPositiveBuildTags_PurelyNegative(t *testing.T) {
	src := []byte(`//go:build !goverter

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.Assert(t, tags == nil, "expected nil, got %v", tags)
}

func TestPositiveBuildTags_MixedNegativePositive(t *testing.T) {
	src := []byte(`//go:build !goverter && other

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.DeepEqual(t, tags, []string{"other"})
}

func TestPositiveBuildTags_DoubleNegationKeepsTag(t *testing.T) {
	src := []byte(`//go:build !(!goverter)

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.DeepEqual(t, tags, []string{"goverter"})
}

func TestPositiveBuildTags_DeduplicatedAndSorted(t *testing.T) {
	src := []byte(`//go:build other && goverter && goverter

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.DeepEqual(t, tags, []string{"goverter", "other"})
}

func TestPositiveBuildTags_PrecededByCommentsAndBlankLines(t *testing.T) {
	src := []byte(`// Copyright 2026 Outreach.

// Description: something.

//go:build goverter

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.DeepEqual(t, tags, []string{"goverter"})
}

func TestPositiveBuildTags_StopsAtPackage(t *testing.T) {
	// Directives after the package declaration are not real build
	// directives — they must be ignored.
	src := []byte(`package foo

//go:build goverter
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.Assert(t, tags == nil)
}

func TestPositiveBuildTags_LegacyPlusBuildIgnored(t *testing.T) {
	// We only honor //go:build per the spec; // +build legacy lines
	// should be skipped without errors.
	src := []byte(`// +build goverter

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.NilError(t, err)
	assert.Assert(t, tags == nil)
}

func TestPositiveBuildTags_MalformedReturnsError(t *testing.T) {
	src := []byte(`//go:build goverter &&

package foo
`)
	tags, err := PositiveBuildTags(src)
	assert.Assert(t, err != nil, "expected error for malformed //go:build")
	assert.Assert(t, tags == nil)
}

func TestBuildConstraintLines(t *testing.T) {
	tests := []struct {
		name        string
		expressions []string
		want        []string
		wantErr     bool
	}{
		{name: "none"},
		{name: "single", expressions: []string{"!goverter"}, want: []string{"//go:build !goverter", "// +build !goverter"}},
		{
			name:        "and",
			expressions: []string{"linux", "!race"},
			want:        []string{"//go:build linux && !race", "// +build linux,!race"},
		},
		{
			name:        "or is grouped",
			expressions: []string{"linux || darwin", "!race"},
			want:        []string{"//go:build (linux || darwin) && !race", "// +build linux darwin", "// +build !race"},
		},
		{name: "invalid", expressions: []string{"linux darwin"}, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := BuildConstraintLines(tt.expressions)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("expected error, got %v", got)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestHasBuildConstraint(t *testing.T) {
	has, expr := HasBuildConstraint([]string{"// doc", "//go:build linux && !race", "// +build linux,!race"})
	if !has || expr != "linux && !race" {
		t.Fatalf("got %v %q", has, expr)
	}
	if has, _ := HasBuildConstraint([]string{"// +build linux"}); !has {
		t.Fatal("legacy constraint not detected")
	}
	if has, _ := HasBuildConstraint([]string{"// package doc"}); has {
		t.Fatal("unexpected constraint")
	}
}
