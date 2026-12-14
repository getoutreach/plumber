package cascadeparam

// A is the root of the cascade: its transformation generates B.
//
// plumber:shape
// plumber:template cascade.b
// plumber:output b_gen.go
type A struct {
	Name string
}

// plumber:param "Target" type="./".B
// @cascade.describe

// Placeholder keeps the comment group above detached from any declaration.
var Placeholder = 1
