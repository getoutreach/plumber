// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements the multi-pass cascade of the shape command. Transformations
// skipped because a plumber:depends_on dependency (or a plumber:context target) did not exist yet
// are retried in later passes, after the packages have been re-inspected with the code generated
// by the previous pass, so chains of dependent transformations converge in a single run.

package shape

import (
	"fmt"
	"sort"
	"strings"

	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/internal/render"
	"github.com/getoutreach/plumber/query/model"
)

// defaultMaxPasses is the number of passes a shape run performs at most when
// Config.MaxPasses is not set.
const defaultMaxPasses = 5

// assignTransformationKeys sets a stable Key on every transformation. The key is built
// from the target node, the transformer kind, the file holding the annotations and the
// (unexpanded) annotations themselves, so it survives re-inspection even when line
// numbers shift because generated code was merged into the annotated file. Identical
// transformations are disambiguated by their collection order.
func assignTransformationKeys(transformations []Transformation) {
	seen := make(map[string]int, len(transformations))
	for i := range transformations {
		base := transformationBaseKey(transformations[i])
		seen[base]++
		transformations[i].Key = fmt.Sprintf("%s#%d", base, seen[base])
	}
}

// transformationBaseKey returns the identity of a transformation without the ordinal.
func transformationBaseKey(t Transformation) string {
	var b strings.Builder
	b.WriteString(nodeKey(t.Node))
	if t.Transformer.IsCollective() {
		// The matched set is part of the identity: when a later pass finds other types
		// the transformation is a new one and renders again.
		b.WriteString("|types:")
		for _, ct := range t.Transformer.GetContextTypes() {
			b.WriteString(ct.Spec.FQN)
			b.WriteString(",")
		}
	}
	b.WriteString("|")
	b.WriteString(t.Transformer.GetName())
	b.WriteString("|")
	b.WriteString(t.Transformer.GetPosition().Filename)
	b.WriteString("|")
	writeAnnotationKey(&b, t.Transformer.GetOptions())
	for _, a := range t.Transformer.GetAnnotations() {
		b.WriteString(";")
		writeAnnotationKey(&b, a)
	}
	return b.String()
}

// nodeKey identifies the node a transformation targets.
func nodeKey(node model.Node) string {
	if node == nil {
		return ""
	}
	if t, ok := node.(*model.Type); ok {
		if t.Spec.FQN != "" {
			return t.Spec.FQN
		}
		if pkg := t.GetPackage(); pkg != nil {
			return fmt.Sprintf("%q.%s", pkg.Path, t.Name)
		}
		return t.Name
	}
	return node.GetPosition().String()
}

// writeAnnotationKey writes a deterministic representation of an annotation.
func writeAnnotationKey(b *strings.Builder, a model.Annotation) {
	b.WriteString(a.Name)
	for _, arg := range a.Args {
		b.WriteString(" ")
		b.WriteString(arg)
	}
	keys := make([]string, 0, len(a.NamedArgs))
	for k := range a.NamedArgs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		b.WriteString(" ")
		b.WriteString(k)
		b.WriteString("=")
		b.WriteString(a.NamedArgs[k])
	}
}

// skippedTransformation is a transformation not executed because of an unmet
// plumber:depends_on dependency.
type skippedTransformation struct {
	Transformation Transformation
	Dependency     string
}

// executionResult records the outcome of executeTransformations.
type executionResult struct {
	// Executed holds the keys of transformations that were rendered (successfully or
	// with a reported error).
	Executed map[string]bool
	// Skipped holds the transformations whose plumber:depends_on dependencies did not
	// resolve, in execution order.
	Skipped []skippedTransformation
}

// cascade tracks the state of transformations across the passes of a shape run.
type cascade struct {
	maxPasses int
	pass      int
	// seen holds the keys of every transformation considered by a previous pass.
	seen map[string]bool
	// pending holds the keys of transformations skipped by the latest pass.
	pending map[string]bool
	// deferred is the number of unresolved plumber:context targets of the latest pass
	// (-1 before the first pass).
	deferred int
}

// newCascade creates the cascade state; maxPasses <= 0 selects defaultMaxPasses.
func newCascade(maxPasses int) *cascade {
	if maxPasses <= 0 {
		maxPasses = defaultMaxPasses
	}
	return &cascade{
		maxPasses: maxPasses,
		seen:      map[string]bool{},
		pending:   map[string]bool{},
		deferred:  -1,
	}
}

// candidate reports whether the transformation should run in the current pass: it was
// not considered before (new, e.g. declared on freshly generated code) or it was
// skipped by the previous pass.
func (c *cascade) candidate(t Transformation) bool {
	return !c.seen[t.Key] || c.pending[t.Key]
}

// selectTransformations returns the transformations to execute in the current pass:
// every candidate plus, for generated mode, every transformation sharing an output file
// with a candidate. Generated outputs are rendered as a whole, so re-rendering one
// transformation of an output requires re-rendering all of them to not lose content.
func (c *cascade) selectTransformations(expanded []Transformation) []Transformation {
	outputs := map[string]bool{}
	for _, t := range expanded {
		if c.candidate(t) && t.Transformer.Mode() != render.ModeInPlace {
			outputs[t.Transformer.Output()] = true
		}
	}
	var selected []Transformation
	for _, t := range expanded {
		if c.candidate(t) || (t.Transformer.Mode() != render.ModeInPlace && outputs[t.Transformer.Output()]) {
			selected = append(selected, t)
		}
	}
	return selected
}

// record stores the outcome of a pass and reports whether another pass should run:
// something is still waiting (skipped transformations or unresolved contexts), the pass
// made progress (a new or previously skipped transformation executed, or a context
// target got resolved) and the pass limit is not reached.
func (c *cascade) record(considered []Transformation, res executionResult, deferred int) bool {
	progress := c.deferred >= 0 && deferred < c.deferred
	for key := range res.Executed {
		if !c.seen[key] || c.pending[key] {
			progress = true
		}
	}
	for _, t := range considered {
		c.seen[t.Key] = true
	}
	c.pending = make(map[string]bool, len(res.Skipped))
	for _, s := range res.Skipped {
		c.pending[s.Transformation.Key] = true
	}
	c.deferred = deferred

	// A collective transformation depends on the set of matching types, which the
	// executed transformations may have changed: re-inspect once more while the
	// passes keep making progress. The run settles when the matched set is stable,
	// i.e. no collective transformation gets a new key.
	collective := false
	for _, t := range considered {
		collective = collective || t.Transformer.IsCollective()
	}

	waiting := len(c.pending) > 0 || deferred > 0 || collective
	return waiting && progress && c.pass < c.maxPasses
}

// reportSkipped notifies the reporter about transformations skipped in the current
// pass. retry tells whether they are retried in the next pass.
func (c *cascade) reportSkipped(ctx *contract.ShapingContext, res executionResult, retry bool) {
	for _, s := range res.Skipped {
		msg := fmt.Sprintf("unmet plumber:depends_on dependency: %s", s.Dependency)
		switch {
		case retry:
			msg += fmt.Sprintf(" (pass %d, retrying after re-inspection)", c.pass)
		case c.pass >= c.maxPasses && c.pass > 1:
			msg += fmt.Sprintf(" (max passes %d reached)", c.maxPasses)
		}
		ctx.TransformerSkipped(s.Transformation.Transformer, s.Transformation.Node, msg)
	}
}
