// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines the fixture type that is targeted by file and line.

package sharedoutput

// Beta derives into generated.go, which Alpha shares.
//
// plumber:derive BetaDerived
// plumber:output generated.go
type Beta struct {
	Count int
}
