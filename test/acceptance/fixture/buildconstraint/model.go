// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines fixture types for build constraints declared with file_build_constraint.

// Package buildconstraint provides fixture types used to test build constraints in generated and inplace outputs.
package buildconstraint

// A sets a build constraint of the generated file.
//
// plumber:shape
// plumber:template bc.linux
// plumber:output gen.go
type A struct{}

// B shares the generated file and sets none.
//
// plumber:shape
// plumber:template bc.plain
// plumber:output gen.go
type B struct{}

// C sets the constraint of a new file created in place.
//
// plumber:shape
// plumber:template bc.linux
// plumber:mode inplace
// plumber:output inplace.go
type C struct{}

// D merges into the same file and sets none: the constraint of C must not leak into
// other files, and D must not change the constraint of inplace.go.
//
// plumber:shape
// plumber:template bc.plain
// plumber:mode inplace
// plumber:output inplace.go
type D struct{}

// E merges in place into a file that does not set a constraint: none is leaked from C.
//
// plumber:shape
// plumber:template bc.plain
// plumber:mode inplace
// plumber:output nobuild.go
type E struct{}

// F requests a constraint for a file that already has a different one: it is kept.
//
// plumber:shape
// plumber:template bc.linux
// plumber:mode inplace
// plumber:output existing.go
type F struct{}

// G and H set different constraints of the same generated file: they are combined.
//
// plumber:shape
// plumber:template bc.linux
// plumber:output multi.go
type G struct{}

// H is the second constraint of multi.go.
//
// plumber:shape
// plumber:template bc.norace
// plumber:output multi.go
type H struct{}
