// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines a fixture type deriving into a file shared with another source file.

// Package sharedoutput provides fixture types used to test file targeting with a shared output file.
package sharedoutput

// Alpha derives into generated.go, which Beta shares.
//
// plumber:derive AlphaDerived
// plumber:output generated.go
type Alpha struct {
	Name string
}
