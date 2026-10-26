// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for splitting comment groups into plumber:context segments.

package shape

import (
	"testing"

	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/query/model"
	"gotest.tools/v3/assert"
)

// ann creates an annotation with the given name and args.
func ann(name string, args ...string) model.Annotation {
	return model.NewAnnotation(name, args)
}

func TestSplitContextSegments(t *testing.T) {
	prefix, segs, err := splitContextSegments(model.Annotations{
		ann("@bundle"),
		ann(contract.OptionContext, "A"),
		ann(contract.TransformationShape),
		ann(contract.OptionMode, "inplace"),
		ann(contract.OptionContext, "B"),
		ann(contract.TransformationDerive, "BView"),
	})
	assert.NilError(t, err)
	assert.Equal(t, len(prefix), 1)
	assert.Equal(t, prefix[0].Name, "@bundle")
	assert.Equal(t, len(segs), 2)
	assert.Equal(t, segs[0].Context.Value(), "A")
	assert.Equal(t, len(segs[0].Annotations), 2)
	assert.Equal(t, segs[1].Context.Value(), "B")
	assert.Equal(t, segs[1].Annotations[0].Value(), "BView")
}

func TestSplitContextSegmentsTransformerBeforeContext(t *testing.T) {
	_, _, err := splitContextSegments(model.Annotations{
		ann(contract.TransformationShape),
		ann(contract.OptionContext, "A"),
	})
	assert.ErrorContains(t, err, "precedes the first plumber:context")
}

func TestBuildTransformersRejectsGroupOnly(t *testing.T) {
	for _, name := range []string{contract.OptionContext, contract.OptionParam} {
		node := &model.CommentGroup{Annotations: model.Annotations{ann(contract.TransformationShape), ann(name, "A")}}
		_, err := buildTransformers(&Config{}, node)
		assert.ErrorContains(t, err, "only allowed in free-floating comment groups")
	}
}

func TestBuildTransformersRejectsContext(t *testing.T) {
	node := &model.CommentGroup{Annotations: model.Annotations{
		ann(contract.TransformationShape),
		ann(contract.OptionContext, "A"),
	}}
	_, err := buildTransformers(&Config{}, node)
	assert.ErrorContains(t, err, "only allowed in free-floating comment groups")
}
