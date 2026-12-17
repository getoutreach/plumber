// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines fixture types for the fqn_exists template function.

// Package fqnexists provides fixture types used to test the fqn_exists template function.
package fqnexists

// Model has a Model_Filter sibling but no Model_Sort one.
//
// plumber:shape
// plumber:template fqn.exists
// plumber:output generated.go
type Model struct{}

// Model_Filter is the masked sibling of Model.
type Model_Filter struct{}
