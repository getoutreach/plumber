package collect

// Worker is a matched type that also generates one.
//
// plumber:shape
// plumber:template collect.generated
// plumber:output generated_gen.go
type Worker struct {
	Name string
}

// Job is a matched type.
type Job struct {
	Name string
}

// Handler is not matched (interface).
type Handler interface {
	Handle()
}
