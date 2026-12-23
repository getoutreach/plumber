// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for handler command template expansion.

package handler

import (
	"testing"

	"gotest.tools/v3/assert"
)

func TestExpandCommandNamedArgs(t *testing.T) {
	tests := []struct {
		name      string
		command   string
		namedArgs map[string]string
		expected  string
	}{
		{
			name:      "field access",
			command:   "gofmt -w {{ .Source.NamedArgs.path }}",
			namedArgs: map[string]string{"path": "internal/x"},
			expected:  "gofmt -w internal/x ",
		},
		{
			name:      "dig with value",
			command:   `gofmt -w {{ dig "path" "." .Source.NamedArgs }}`,
			namedArgs: map[string]string{"path": "internal/x"},
			expected:  "gofmt -w internal/x ",
		},
		{
			name:      "dig default",
			command:   `gofmt -w {{ dig "path" "." .Source.NamedArgs }}`,
			namedArgs: nil,
			expected:  "gofmt -w . ",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := expandCommand(tt.command, nil, tt.namedArgs)
			assert.NilError(t, err)
			assert.Equal(t, got, tt.expected)
		})
	}
}

// TestExpandCommandKeepsArgs checks that expanding the args of one notification group does not
// change the configured args used for the next group.
func TestExpandCommandKeepsArgs(t *testing.T) {
	args := []string{"{{ .Source.NamedArgs.path }}"}

	first, err := expandCommand("run", args, map[string]string{"path": "a"})
	assert.NilError(t, err)
	second, err := expandCommand("run", args, map[string]string{"path": "b"})
	assert.NilError(t, err)

	assert.Equal(t, first, `run "a"`)
	assert.Equal(t, second, `run "b"`)
	assert.DeepEqual(t, args, []string{"{{ .Source.NamedArgs.path }}"})
}
