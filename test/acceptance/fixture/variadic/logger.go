package variadic

import "time"

// plumber:shape LoggerForward
// plumber:template forward
// plumber:output forward.go
type Logger interface {
	Log(format string, args ...any)
	Sum(base int, xs ...int) int
	Wait(ds ...time.Duration) error
	Plain(values []string) string
}
