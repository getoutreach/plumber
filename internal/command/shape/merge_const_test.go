// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: Tests for merging generated constants into existing const blocks: insertion of
// missing constants in template order, positional (iota) groups, standalone-to-group
// conversion, doc merging, @overridden and idempotency.

package shape

import (
	"strings"
	"testing"

	"gotest.tools/v3/assert"
)

// mergeConstRun inspects existing (as consts.go), merges generated and returns the
// restored consts.go plus the number of modified files.
func mergeConstRun(t *testing.T, name, existing, generated string) (merged string, modified int) {
	t.Helper()
	pkg, dir := inspectVarFixture(t, name, map[string]string{
		"consts.go": strings.ReplaceAll(existing, "PKG", name),
	})
	gen := parseGeneratedLikeInplace(t, pkg, strings.ReplaceAll(generated, "PKG", name))
	files, err := Merge(pkg, gen, "consts.go")
	assert.NilError(t, err)
	out := restoreFiles(t, pkg, dir, files)
	if src, ok := out["consts.go"]; ok {
		return strings.ReplaceAll(src, name, "PKG"), len(files)
	}
	return "", len(files)
}

const articleFieldsExisting = `package PKG

type FieldName_Article string

const (
	Field_Article_ID        FieldName_Article = "ID"
	Field_Article_UUID      FieldName_Article = "UUID"
	Field_Article_Title     FieldName_Article = "Title"
	Field_Article_Content   FieldName_Article = "Content"
	Field_Article_CreatedAt FieldName_Article = "CreatedAt"
	Field_Article_UpdatedAt FieldName_Article = "UpdatedAt"
)
`

const articleFieldsGenerated = `package PKG

const (
	Field_Article_ID        FieldName_Article = "ID"
	Field_Article_UUID      FieldName_Article = "UUID"
	Field_Article_Title     FieldName_Article = "Title"
	Field_Article_Content   FieldName_Article = "Content"
	Field_Article_Status    FieldName_Article = "Status"
	Field_Article_CreatedAt FieldName_Article = "CreatedAt"
	Field_Article_UpdatedAt FieldName_Article = "UpdatedAt"
	Field_Article_Author    FieldName_Article = "Author"
)
`

func TestMergeConst_InsertsMissingIntoExistingBlock(t *testing.T) {
	got, n := mergeConstRun(t, "merge_const_insert", articleFieldsExisting, articleFieldsGenerated)
	assert.Equal(t, n, 1)
	assert.Equal(t, got, `package PKG

type FieldName_Article string

const (
	Field_Article_ID        FieldName_Article = "ID"
	Field_Article_UUID      FieldName_Article = "UUID"
	Field_Article_Title     FieldName_Article = "Title"
	Field_Article_Content   FieldName_Article = "Content"
	Field_Article_Status    FieldName_Article = "Status"
	Field_Article_CreatedAt FieldName_Article = "CreatedAt"
	Field_Article_UpdatedAt FieldName_Article = "UpdatedAt"
	Field_Article_Author    FieldName_Article = "Author"
)
`)
}

func TestMergeConst_InsertIsIdempotent(t *testing.T) {
	existing, _ := mergeConstRun(t, "merge_const_idem", articleFieldsExisting, articleFieldsGenerated)
	again, n := mergeConstRun(t, "merge_const_idem", existing, articleFieldsGenerated)
	assert.Equal(t, n, 0, "second merge must not modify anything")
	assert.Equal(t, again, "")
}

func TestMergeConst_ExistingValuesKept(t *testing.T) {
	got, _ := mergeConstRun(t, "merge_const_keep", `package PKG

const (
	B = "custom"
)
`, `package PKG

const (
	A = "a"
	B = "b"
)
`)
	assert.Assert(t, strings.Contains(got, "A = \"a\"\n\tB = \"custom\""), got)
}

func TestMergeConst_StandaloneBecomesGroup(t *testing.T) {
	got, _ := mergeConstRun(t, "merge_const_standalone", `package PKG

// A is documented.
const A = "a"
`, `package PKG

const (
	A = "a"
	B = "b"
)
`)
	assert.Equal(t, got, `package PKG

// A is documented.
const (
	A = "a"
	B = "b"
)
`)
}

func TestMergeConst_MergesDocs(t *testing.T) {
	got, _ := mergeConstRun(t, "merge_const_docs", `package PKG

const (
	A = "a"
)
`, `package PKG

// Group doc.
const (
	// A is generated.
	A = "a"
)
`)
	assert.Assert(t, strings.Contains(got, "// Group doc.\nconst ("), got)
	assert.Assert(t, strings.Contains(got, "\t// A is generated.\n\tA = \"a\""), got)
}

func TestMergeConst_IotaAppendsAfterIdenticalPrefix(t *testing.T) {
	got, _ := mergeConstRun(t, "merge_const_iota_append", `package PKG

const (
	A = iota
	B
)
`, `package PKG

const (
	A = iota
	B
	C
)
`)
	assert.Assert(t, strings.Contains(got, "A = iota\n\tB\n\tC\n)"), got)
}

func TestMergeConst_IotaSkipsMiddleInsert(t *testing.T) {
	existing := `package PKG

const (
	A = iota
	C
)
`
	got, n := mergeConstRun(t, "merge_const_iota_middle", existing, `package PKG

const (
	A = iota
	B
	C
)
`)
	assert.Equal(t, n, 0, "inserting B would shift C")
	assert.Equal(t, got, "")
}

func TestMergeConst_OverriddenBlockUntouched(t *testing.T) {
	got, n := mergeConstRun(t, "merge_const_overridden", `package PKG

// @overridden
const (
	A = "a"
)
`, `package PKG

// Generated doc.
const (
	A = "a"
	B = "b"
)
`)
	assert.Equal(t, n, 0)
	assert.Equal(t, got, "")
}

func TestMergeConst_InsertedTypeKeepsImport(t *testing.T) {
	got, _ := mergeConstRun(t, "merge_const_import", `package PKG

const (
	A = 1
)
`, `package PKG

import "time"

const (
	A = 1
	B time.Duration = 2
)
`)
	assert.Assert(t, strings.Contains(got, `import "time"`), got)
	assert.Assert(t, strings.Contains(got, "B time.Duration = 2"), got)
}
