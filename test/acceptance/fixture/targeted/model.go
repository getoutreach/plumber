// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines a fixture type with no annotations for testing targeted single-type mode.

// Package targeted provides fixture types used to test plumber shape targeted mode.
package targeted

// Worker is a plain struct with no plumber annotations.
// It will be targeted programmatically via the --type flag.
type Worker struct {
	Name        string
	Concurrency int
}

// Sibling is annotated directly and writes into the same generated file the targeted
// macro writes to, so regenerating that file must keep its output.
//
// plumber:derive SiblingDerived
// plumber:output generated.go
type Sibling struct {
	Label string
}
