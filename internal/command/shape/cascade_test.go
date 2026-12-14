// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for the multi-pass shape cascade: transformation keys, per-pass
// selection, progress tracking and skipping of transformations with unmet dependencies.

package shape

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/command/shape/structure"
	"github.com/getoutreach/plumber/query/model"
	"gotest.tools/v3/assert"
)

// cascadeTransformation builds a shape transformation on a type named typeName declared
// in a file at the given line, carrying the given annotations.
func cascadeTransformation(typeName string, line int, annotations ...model.Annotation) Transformation {
	pkg := &model.Package{Path: "example.com/p"}
	node := &model.Type{
		TypeNode: &model.TypeNode{Package: pkg},
		Name:     typeName,
		Spec:     model.TypeSpec{FQN: `"example.com/p".` + typeName},
	}
	return Transformation{
		Node: node,
		Transformer: &Shaper{BasicTransformer: BasicTransformer{
			Name:        "shape",
			Package:     pkg,
			Position:    model.Position{Filename: "/src/p/model.go", Line: line},
			Annotations: annotations,
		}},
	}
}

func output(file string) model.Annotation {
	return model.NewAnnotation(contract.OptionOutput, []string{file})
}

func inplace() model.Annotation {
	return model.NewAnnotation(contract.OptionMode, []string{"inplace"})
}

func TestAssignTransformationKeys(t *testing.T) {
	first := []Transformation{
		cascadeTransformation("A", 3, output("a.go")),
		cascadeTransformation("A", 3, output("a.go")),
		cascadeTransformation("A", 3, output("b.go")),
	}
	// Same transformations after re-inspection: fresh objects, shifted lines.
	second := []Transformation{
		cascadeTransformation("A", 10, output("a.go")),
		cascadeTransformation("A", 10, output("a.go")),
		cascadeTransformation("A", 10, output("b.go")),
	}
	assignTransformationKeys(first)
	assignTransformationKeys(second)

	for i := range first {
		assert.Equal(t, first[i].Key, second[i].Key, "key %d must survive re-inspection", i)
	}
	assert.Assert(t, first[0].Key != first[1].Key, "identical transformations are disambiguated")
	assert.Assert(t, first[0].Key != first[2].Key, "different annotations give different keys")
}

func TestCascadeSelectAndRecord(t *testing.T) {
	c := newCascade(3)
	ts := []Transformation{
		cascadeTransformation("A", 1, output("gen.go")),           // generated, runs in pass 1
		cascadeTransformation("B", 1, output("gen.go")),           // generated, skipped in pass 1
		cascadeTransformation("C", 1, output("other.go")),         // generated, unrelated output
		cascadeTransformation("D", 1, output("in.go"), inplace()), // inplace, runs in pass 1
	}
	assignTransformationKeys(ts)

	// Pass 1: everything is new.
	c.pass++
	assert.Equal(t, len(c.selectTransformations(ts)), 4)
	res := executionResult{
		Executed: map[string]bool{ts[0].Key: true, ts[2].Key: true, ts[3].Key: true},
		Skipped:  []skippedTransformation{{Transformation: ts[1], Dependency: "X"}},
	}
	assert.Assert(t, c.record(ts, res, 0), "pass 1 made progress and B is waiting")

	// Pass 2: B is retried together with A (same generated output); C and D are not.
	c.pass++
	selected := c.selectTransformations(ts)
	names := make([]string, 0, len(selected))
	for _, s := range selected {
		names = append(names, s.Node.(*model.Type).Name)
	}
	assert.DeepEqual(t, names, []string{"A", "B"})

	// B still skipped and only the already executed sibling A re-ran: no progress.
	res = executionResult{
		Executed: map[string]bool{ts[0].Key: true},
		Skipped:  []skippedTransformation{{Transformation: ts[1], Dependency: "X"}},
	}
	assert.Assert(t, !c.record(ts, res, 0), "no progress stops the cascade")
}

func TestCascadeRecordStopsAtMaxPasses(t *testing.T) {
	c := newCascade(2)
	ts := []Transformation{cascadeTransformation("A", 1), cascadeTransformation("B", 1)}
	assignTransformationKeys(ts)

	c.pass = 2
	res := executionResult{
		Executed: map[string]bool{ts[0].Key: true},
		Skipped:  []skippedTransformation{{Transformation: ts[1], Dependency: "X"}},
	}
	assert.Assert(t, !c.record(ts, res, 0), "max passes reached")
}

func TestCascadeRecordDeferredContexts(t *testing.T) {
	c := newCascade(5)
	c.pass = 1
	assert.Assert(t, !c.record(nil, executionResult{}, 1), "nothing executed in pass 1: no progress")

	c = newCascade(5)
	ts := []Transformation{cascadeTransformation("A", 1)}
	assignTransformationKeys(ts)
	c.pass = 1
	assert.Assert(t, c.record(ts, executionResult{Executed: map[string]bool{ts[0].Key: true}}, 2))
	c.pass = 2
	assert.Assert(t, c.record(ts, executionResult{Executed: map[string]bool{}}, 1), "a resolved context is progress")
	c.pass = 3
	assert.Assert(t, !c.record(ts, executionResult{Executed: map[string]bool{}}, 1), "unchanged deferred count stops")
}

// TestExecuteTransformationsSkipsUnmetDependency verifies that a transformation whose
// plumber:depends_on does not resolve is not rendered (its generated output is left
// untouched) and is returned as skipped.
func TestExecuteTransformationsSkipsUnmetDependency(t *testing.T) {
	dir := t.TempDir()
	out := filepath.Join(dir, "gen.go")
	tr := cascadeTransformation("A", 1,
		output(out),
		model.NewAnnotation(contract.OptionDependsOn, []string{`"./".Missing`}),
	)
	tr.Key = "a"

	ctx := contract.NewShapingContext(t.Context(), nil, nil, &structure.NoopResolver{})
	res, err := executeTransformations(ctx, &Config{}, nil, []Transformation{tr})
	assert.NilError(t, err)
	assert.Equal(t, len(res.Executed), 0)
	assert.Equal(t, len(res.Skipped), 1)
	assert.Equal(t, res.Skipped[0].Dependency, `"example.com/p".Missing`)

	_, statErr := os.Stat(out)
	assert.Assert(t, os.IsNotExist(statErr), "skipped generated output must not be written")
}
