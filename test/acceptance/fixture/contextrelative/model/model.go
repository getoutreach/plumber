package model

// Worker shares its name with the context type; it must stay untouched.
type Worker struct {
	ID string
}

// Owner is resolved through plumber:scope relative to this package.
type Owner struct{}
