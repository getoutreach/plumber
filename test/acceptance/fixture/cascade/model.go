package cascade

// A is the root of the cascade: its transformation generates B.
//
// plumber:shape
// plumber:template cascade.b
// plumber:output b_gen.go
type A struct {
	Name string
}

// plumber:context "./".A
// plumber:shape
// plumber:template cascade.c
// plumber:output c_gen.go
// plumber:depends_on "./".B
//
// plumber:context "./".C
// plumber:shape
// plumber:template cascade.d
// plumber:output d_gen.go

// Placeholder keeps the comment group above detached from any declaration.
var Placeholder = 1
