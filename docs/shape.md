# Plumber Shape

The `shape` command performs **annotation-driven code generation** over Go source files. It
scans packages for special `plumber:*` comment annotations, then either generates new Go
files or merges derived fields into existing structs — without requiring external templates
by default.

## Quick start

```shell
go run github.com/getoutreach/plumber/cmd/plumber@version shape [--config plumber.shape.yaml] [file[:line] ...]
```

By default, the command scans directories listed in the `workingDirs` config property.
When `workingDirs` is not set, it defaults to `./...` (recursive scan from the current
directory).

### File targeting

Positional arguments accept file paths with optional line numbers to restrict which
transformations are executed:

```shell
# Run only transformations from types declared in model.go
plumber shape --config plumber.yaml ./internal/pkg/model.go

# Run the transformation at or above line 30 in model.go
plumber shape --config plumber.yaml ./internal/pkg/model.go:30

# Multiple targets
plumber shape --config plumber.yaml ./pkg/a.go:15 ./pkg/b.go
```

**Line matching rules:**

| Line points to | Behaviour |
|---|---|
| A `plumber:derive` / `plumber:shape` / `plumber:render` annotation | Only that specific transformation is executed |
| A modifier annotation (`plumber:template`, `plumber:filter`, etc.) | The nearest entry-point annotation **above** is selected |
| The type declaration itself or a non-annotation line within the doc comment | All transformations for that node are executed |
| A line outside any annotated node | Error |

A generated output file is rewritten from every transformation targeting it. So besides the
selected transformations, `shape` also runs all other transformations (from any file or line)
that write to the same output file; transformations writing to other files are not run.

When no positional arguments are provided, all transformations from the scanned packages
are executed (original behaviour).

### Single-type mode

Instead of scanning all types for annotations, you can target a specific type and apply a
named macro programmatically:

```shell
go run github.com/getoutreach/plumber/cmd/plumber@version shape target \
  --config plumber.shape.yaml \
  --type '"github.com/example/pkg".MyService' \
  --macro '@derive' \
  --macro-arg DerivedName \
  --macro-arg AnotherArg \
  --macro-named-arg file=generated.go \
  --macro-named-arg mode=inplace
```

| Flag | Type | Description |
|---|---|---|
| `--type` | string | FQN of the target type (or unqualified name if unique) |
| `--macro` | string | Macro name to apply (must exist in config) |
| `--macro-arg` | string (repeatable) | Positional arg passed to the macro |
| `--macro-named-arg` | string (repeatable) | Named arg as `key=value` passed to the macro |

When `--type` and `--macro` are both provided, the command operates in **exclusive mode**:
it bypasses the annotation scan and only processes the specified type with the named macro.
The `workingDirs` config property (or the default `./...`) determines which packages are
loaded so that the type can be resolved.

A generated output file is rewritten from every transformation targeting it. To keep
nothing from being lost, the command also runs all other transformations (from annotations
anywhere in the loaded packages) that write to the same output file as the targeted macro.
Transformations writing to other files are not run.

The type can be specified as:
- A **fully-qualified name**: `"github.com/example/pkg".MyService`
- An **unqualified name**: `MyService` (matches the first type with that name across all
  loaded packages)

The macro is expanded with the provided `--macro-arg` and `--macro-named-arg` values as
its `.Source.Args` and `.Source.NamedArgs` template context, exactly as if the type had a
`// @<macro-name> arg1 arg2 key=value` annotation in source code.

---

## Annotation reference

Annotations are written in Go doc-comments, one per line, with the format:

```
// plumber:<option> [arg1 arg2 ...]
```

### Entry-point annotations

These open a new transformation block. Every subsequent annotation until the next entry
point (or end of type) is attached to this transformation.

| Annotation | Description |
|---|---|
| `plumber:derive` | Derive a new struct containing a filtered subset of the annotated struct's fields. Only works on `struct` types. |
| `plumber:shape` | Shape a type using a Go template. Works on both `struct` and `interface` types. |
| `plumber:render` | Render a user template that defines `plumber/command/render`. No built-in template, any type kind, and the type is optional: see [Rendering without a type](#rendering-without-a-type-plumberrender). |

### Modifier annotations

These refine the behaviour of the active transformation.

| Annotation | Args | Description |
|---|---|---|
| `plumber:name` | `<NewName>` | Name of the generated type or function. Defaults to the source type name. |
| `plumber:output` | `<file>` | Output filename relative to the directory of the annotated source (for `plumber:context` blocks: the file holding the comment, or the directory selected by `relative_to`, see [Output location](#output-location-relative_to)). In `inplace` mode an explicit output is also where new methods are placed (see [Declaration placement](#declaration-placement)). The value is a Go `text/template` (see [Output filename templates](#output-filename-templates)) exposing `.Filename`, `.Name`, `.Ext` and the `suffixed` function. Defaults to `generated.go`. |
| `plumber:mode` | `generated` \| `inplace` | Generation mode (see below). Defaults to `generated`. |
| `plumber:template` | `<template-name>` | Go template to apply. Can be specified multiple times. |
| `plumber:mixin` | `<mixin-name>` | Expands to a set of annotations defined in config under `plumber.shape.mixins`. |
| `plumber:filter` | `<fn> [arg...]` | Field filter predicate. E.g. `annotation.has is:filtrable` keeps only fields annotated with `is:filtrable`. |
| `plumber:ignore` | `<FieldName>` | Exclude a specific field from the output. |
| `plumber:field_wrapper` | `<wrapper-name>` | Apply a type wrapper (defined in config) to each included field's type. |
| `plumber:receiver` | `<ReceiverType>` | Override the receiver type for generated methods. |
| `plumber:comment` | `<text>` | Append a comment to the generated declaration. |
| `plumber:context` | `<pkg/Type> \| <pkg> [matcher=<name> [collect=true]] [relative_to=<context\|structure:name\|FQN>]` | Used in **free-floating comment groups** to point the transformations following it at a specific model type (fully qualified). A group may contain several contexts; see [Multiple contexts](#multiple-contexts). Rejected on declarations. |
| `plumber:scope` | `"<Name>" type="<FQN>" [optional=true] \| value="<VALUE>"` | Inject a resolved type into the template scope under `.Scope.Custom.<Name>`. With `optional=true` an empty or unresolvable type yields nil instead of an error. Can be specified multiple times. |
| `plumber:depends_on` | `<FQN>` | Skip the entire transformation when the referenced type cannot be resolved in the inspected packages; it is retried in the next pass once generated (see [Cascading passes](#cascading-passes)). Can be specified multiple times — every dependency must resolve. |
| `plumber:notify` | `<handler> [key=value ...]` | Trigger a named handler at the end of the shape run. Named arguments are aggregated across all notifications targeting the same handler and passed to the handler's command template. |

### Multiple contexts

`plumber:context` is only valid in a **free-floating comment group** (one not attached to a
declaration); on a declaration — directly or through a macro — it is an error. A group may
contain several contexts. Each `plumber:context` starts a segment that applies to the
transformations following it, up to the next `plumber:context`:

```go
// plumber:context "./".Worker
// plumber:shape
// plumber:template describe
// plumber:output worker_describe.go
//
// plumber:context "./".Job
// plumber:shape
// plumber:template describe
// plumber:output job_describe.go
```

Modifiers attach to the nearest transformation above them, as everywhere else. A
transformation placed before the first `plumber:context` of a group has no target and is
an error.

A context can come from a macro and its value may be a template: `[[ ]]` in macro content
(see [Macro content templates](#macro-content-templates--)) or a quoted `{{ }}` value,
which is expanded with `.Params`, `.Source`, `.Package` and `.Type` (the comment group)
before the target is resolved. One macro can therefore produce several context segments,
see [Macro params](#macro-params) and [Slots](#slots).

### Rendering without a type (`plumber:render`)

`plumber:shape` and `plumber:derive` need a struct or interface to work on. `plumber:render`
has no built-in template and no such restriction: it renders the `plumber/command/render`
template defined by its `plumber:template` templates, for any type kind or for no type at all.

A `plumber:context` that is a bare package path, with neither a type nor `matcher=`, targets
the package itself:

```go
// plumber:context ./payload
// plumber:render
// plumber:template payload.registry
// plumber:output registry.go
```

```
{{define "plumber/command/render"}}
func PayloadNames() []string {
	return []string{ {{- range $.Scope.Context.Package.Types }}"{{ .Name }}",{{ end -}} }
}
{{end}}
```

In such a transformation `$.Type` is `nil`; use `$.Scope.Context.Package` (the target
package, a `*model.Package`), `$.Scope.Params` and `$.Scope.Custom`. `plumber:shape` and
`plumber:derive` fail on a package context. `relative_to=context` resolves to the directory of
the context package, so a relative `plumber:output` lands next to the package's types. With a type context (`plumber:context "./".Worker`) or on a declaration,
`$.Type` is set and `$.Scope.Context.Package` is `nil`. The template runs once per context:
one transformation per package context, not per type.

#### Collecting matched types (`collect=true`)

A matcher context normally produces one transformation per matched type. With `collect=true`
(requires `matcher=`) it produces **one** transformation over all of them, for output that
aggregates the types: registries, dispatch tables, a union converter.

```go
// plumber:context ./payload matcher=blueprint.database.matcher.jet.model.jsonb collect=true
// plumber:render
// plumber:template payload.registry
// plumber:output registry.go
```

```
{{define "plumber/command/render"}}
var Payloads = []any{ {{ range $.Scope.Context.Types }}{{ .Name }}{}, {{ end }} }
{{end}}
```

- Only `plumber:render` is allowed: the built-in `shape` and `derive` templates work on a
  single type, so they fail in a collective context.
- `$.Type` is `nil`. `$.Scope.Context.Package` is the package and `$.Scope.Context.Types` the
  matched `[]*model.Type`, sorted by FQN so the output is deterministic. A matcher that selects
  nothing renders with an empty list, guard it with `{{ if }}`.
- `relative_to=context` resolves to the directory of the package.
- The matched set is part of the transformation's identity in [Cascading passes](#cascading-passes):
  it renders again when a later pass finds other matching types (for example generated by another
  transformation of the run). Because that cannot be known beforehand, a run with a collective
  transformation re-inspects once more after every pass that executed something new, until the
  matched set is stable (bounded by `maxPasses`). A template that generates types matching its
  own matcher never settles and stops at `maxPasses`.

#### Matcher rules

A named matcher (`matchers:` in the config) holds `matches` rules; a type is selected when any rule
matches (OR):

| Rule | Matches when |
|------|--------------|
| `kind:<kind>` | the type's kind is `<kind>` (e.g. `kind:struct`) |
| `fqn:<fqn>` | the type's FQN is `<fqn>` |
| `annotation.has:<name>` | the type carries the annotation `<name>` |
| `method.annotation.has:<name>` | a method of the (struct) type carries the annotation `<name>` in its doc comment |
| `type.is:<flag>` | the type has the flag (`boolean`, `integer`, `string`, `numeric`, ...) |

Unexported types are inspected as well, so a matcher can select e.g. the gqlgen resolver structs
(`queryResolver`, `mutationResolver`) through annotations on their methods. Methods expose their
`Doc` and `Annotations` to templates (`$t.Struct.Methods`), as do package functions.

#### Output location (`relative_to`)

By default a relative `plumber:output` of a context segment is resolved against the
directory of the file holding the comment, so the output lands in the comment's package
even when the context type lives elsewhere. The `relative_to` named argument changes that
base directory:

```go
// plumber:context "../entity".Worker relative_to=context
// plumber:shape
// plumber:template describe
// plumber:mode inplace
// plumber:output worker_describe.go      → ../entity/worker_describe.go
//
// plumber:context "../entity".Job relative_to="structure:domain.entity"
// plumber:shape
// plumber:template describe
// plumber:output job_describe.go         → <structure domain.entity dir>/job_describe.go
```

| `relative_to` value | Base directory |
|---|---|
| *(absent)* | Directory of the file holding the comment (default). |
| `context` | Directory of the file declaring the context type itself (each matched type in matcher mode). |
| `structure:<name>[/extra]` | The resolved [structure](#configuration-file-plumbershapeyaml) path. No type needs to exist there yet. |
| Type FQN (`"pkg/path".Type`, `"./rel".Type`, `"structure:<name>".Type`) | Directory of the file declaring that type. Relative paths resolve against the comment's package. |

- The base also feeds the output filename template data (`.Output.*`, `filename_suffixed`).
  Absolute outputs are unaffected.
- The resolved directory must hold an inspected Go package, which becomes the destination
  package. In `inplace` mode this lets new methods be merged next to the context type.
- Relative FQNs in `plumber:scope` and `plumber:depends_on` keep resolving against the
  **comment's** package, like `plumber:context` itself.
- `relative_to` also works with matcher contexts
  (`plumber:context ./entity matcher=x relative_to=context`); with `context` the base is
  resolved per matched type, other values apply to every matched type.

---

### Conditional execution (`plumber:depends_on`)

`plumber:depends_on` declares a hard dependency on another type. When the referenced type
cannot be resolved within the inspected packages, the transformation is silently skipped
(no error, no output). This is useful when a transformer should only run if an optional
collaborator (an adapter, a derived model, …) is present.

```go
// plumber:shape
// plumber:template grpc-handler
// plumber:depends_on "github.com/example/proto".Service
// plumber:depends_on "github.com/example/store".Repository
type GrpcServer struct { ... }
```

The annotation accepts a single FQN value and may appear multiple times on the same
transformation. Resolution uses the same FQN parser as `plumber:scope`. Malformed FQNs
produce a build error; an FQN that simply does not resolve is treated as a normal "skip"
signal. Dependencies are checked before anything is rendered: a skipped transformation
does not trigger its `plumber:notify` handlers, and a `generated` output file whose
transformations are all skipped is left untouched.

#### Cascading passes

A dependency is often produced by another transformation of the same run. `plumber shape`
therefore runs in **passes**: after a pass that generated code while some transformations
were skipped, the packages are re-inspected and a new pass runs

- the transformations skipped by the previous pass (their dependency may now exist),
- transformations that did not exist before (e.g. annotations on freshly generated code),
- `plumber:context` segments whose target type (or matcher package / `relative_to` type)
  was not found yet.

Transformations that already ran are not repeated — except that a `generated` output is
always rendered as a whole, so the other transformations writing the same file re-render
with it. The run stops when nothing is waiting, when a pass makes no progress, or after
`maxPasses` passes (default `5`; config `plumber.shape.maxPasses`, flag
`plumber shape --max-passes N`, `1` disables cascading). Transformations still skipped at
the end are reported as skipped; `plumber:context` targets that never resolved are
reported as errors.

```go
// plumber:shape
// plumber:template model.b        → generates type B (pass 1)
type A struct{}

// plumber:context "./".A
// plumber:shape
// plumber:template model.c        → generates type C once B exists (pass 2)
// plumber:depends_on "./".B
//
// plumber:context "./".C          → C does not exist before pass 2
// plumber:shape
// plumber:template model.d        → runs in pass 3
```

Each re-inspection type-checks the packages, so the code generated by a pass must
compile; otherwise the cascade stops with the inspection error. Transformations are
identified across passes by their target type, transformer, annotation file and
annotations (not line numbers), so code merged into the annotated file does not make them
run twice.

---

### Custom scope (`plumber:scope`)

`plumber:scope` injects additional resolved types into the template rendering scope,
making them available as `.Scope.Custom.<Name>`. This is useful when a template needs
to reference types beyond the subject type being transformed.

```go
// plumber:shape
// plumber:template my-adapter
// plumber:scope "Target" type="github.com/example/pkg".TargetService
// plumber:scope "Config" type="github.com/example/pkg".AdapterConfig
type MyAdapter struct { ... }
```

Inside the template, the resolved types are accessible as full `*model.Type` values:

```
{{ .Scope.Custom.Target.Struct.Fields }}
{{ .Scope.Custom.Config.Spec.Name }}
```

Each `plumber:scope` annotation requires:
- A **positional argument** — the key name under `.Scope.Custom`
- A **`type=` named argument** — a fully-qualified Go type name (FQN)

The FQN must reference a type that is present in the inspected packages. Multiple
`plumber:scope` annotations can appear on the same transformation.

Add `optional=true` to make a type scope optional: an empty type (e.g. an unset macro
argument) or a type that is not found does not fail — `.Scope.Custom.<Name>` is set to
nil instead, so guard it with `with`. Malformed FQNs still fail.

```yaml
# macro annotation; adapter_row is an optional macro argument
- name: plumber:scope
  args: [AdapterRow]
  namedArgs: { type: '{{ dig "adapter_row" "" .Source.NamedArgs }}', optional: "true" }
```

```
{{ with $.Scope.Custom.AdapterRow }}{{ .Name }}{{ end }}
```

---

### Notifications and handlers (`plumber:notify`)

`plumber:notify` triggers a named handler command at the end of the shape run. This is
useful for running post-generation tools (e.g., `goverter`, `protoc`, linters) that
operate on generated output.

```go
// plumber:shape
// plumber:template converter
// plumber:notify goverter path="internal/converters"
type Converter struct { ... }
```

The first positional argument is the **handler name**. Named arguments (`key=value`) are
collected across all `plumber:notify` annotations targeting the same handler and made
available as aggregated slices in the handler's command template.

Multiple transformers can notify the same handler — their named arguments are aggregated:

```go
// plumber:derive
// plumber:notify goverter path="internal/adapters"
type AdapterA struct { ... }

// plumber:derive
// plumber:notify goverter path="internal/models"
type ModelB struct { ... }
```

Both `path` values (`"internal/adapters"`, `"internal/models"`) are collected and available
to the handler command template as `.Source.NamedArgs.path` (a `[]string`).

#### Defining handlers in config

Handlers are defined in `plumber.shape.yaml` under the `handlers` key:

```yaml
plumber.shape:
  handlers:
    - plumber.handler:
        name: goverter
        command: "goverter gen {{ .Source.NamedArgs.path | join \" \" }}"
```

| Field | Description |
|---|---|
| `name` | Handler identifier referenced by `plumber:notify` annotations. |
| `command` | Go `text/template` string expanded with the aggregated named arguments and executed via `sh -c`. |

#### Command template context

The handler command template has access to:

| Field | Type | Description |
|---|---|---|
| `.Source.NamedArgs` | `map[string]any` | Named arguments of the `plumber:notify` being executed (values are strings). The command runs once per distinct set of named arguments. Use `{{ dig "key" "default" .Source.NamedArgs }}` for optional arguments. |

Standard [sprig](https://masterminds.github.io/sprig/) template functions and plumber
generic functions are available in the template.

#### Example

Given:

```go
// plumber:shape
// plumber:notify goverter path="./internal/convert" path="./pkg/api"
type ConvertService struct { ... }

// plumber:derive
// plumber:notify goverter path="./internal/models"
type Model struct { ... }
```

And config:

```yaml
plumber.shape:
  handlers:
    - plumber.handler:
        name: goverter
        command: "goverter gen {{ .Source.NamedArgs.path | join \" \" }}"
```

After all transformations complete, the handler executes:

```shell
sh -c "goverter gen ./internal/convert ./pkg/api ./internal/models"
```

Handler execution errors cause the shape command to fail. Handler events are reported
through the reporter system (terminal logs or TUI panels) for visibility.

---

## Modes

### `generated` (default)

Creates a brand-new Go file. The file header `// Generated file by plumber shape function. DON'T edit manually.`
is added automatically.  The output preserves `plumber::Block(...)` comment fences so that
hand-written extensions survive re-generation.

```go
// plumber:derive DerivedModel
// plumber:mixin  mixing.model.filtrable
// plumber:output generated.go
type Model struct {
    // Name
    //
    // is:filtrable
    Name string

    Concurrency int  // not filtrable — excluded by the mixin

    // Closer
    //
    // is:filtrable
    Closer OpenCloser
}
```

Produces `generated.go`:

```go
// Generated file by plumber shape function. DON'T edit manually.
package generated

// <<plumber::Block(header)>>
// <</plumber::Block>>

// DerivedModel is derived from "<pkg>".Model.
type DerivedModel struct {
    Name   string
    Closer OpenCloser
    // <<plumber::Block(extra-DerivedModel)>>
    // <</plumber::Block>>
}

// <<plumber::Block(footer)>>
// <</plumber::Block>>
```

### `inplace`

Merges the derived fields into an **existing struct** in the same package.  The command
adds only fields that are not already present (idempotent).

If the target type **does not yet exist** in the package, the synthesized declaration is
appended to the file named by `plumber:output` (or `generated.go` when the annotation is
omitted).  The file is created on demand.  This means inplace mode can be used for the
initial generation as well as subsequent merges — re-running `shape` is always safe.

The intermediate template fragment used during rendering is independent of `plumber:output`
— only the final merge target honours the annotation.

```go
// plumber:derive
// plumber:mode  inplace
// plumber:name  ModelBlended
type Model struct {
    Name        string
    Concurrency int
    Closer      OpenCloser
    Queues      []string
    Complex     complex.Complex
}
```

Before running `shape`, `blended.go` contains:

```go
type ModelBlended struct{}
```

After running `shape`, `blended.go` becomes:

```go
type ModelBlended struct {
    Name        string
    Concurrency int
    Closer      OpenCloser
    Queues      []string
    Complex     complex.Complex
}
```

The import block is updated automatically.

#### Inplace merge mechanics

When `plumber:mode inplace` is set, the shape command renders the template into a
temporary Go file, parses it with a DST decorator, and merges each declaration into the
existing file.  The merge is **idempotent** — running the command twice produces the same
result.  Every merge operation adds what is missing without removing anything the user
has written.

##### Opting out with `@overridden`

Annotate an existing root-level declaration (function, method, variable, constant or type)
with `@overridden` to take ownership of it: the merge leaves it **exactly as written**: no
doc comment, parameter, body, struct field, interface method or initializer updates.
Other declarations from the same template are still merged normally.

```go
// Build creates the client with custom wiring.
//
// @overridden
func Build(cfg Config) *Client {
	return newCustomClient(cfg)
}
```

As with every annotation, `@overridden` must sit in its own comment paragraph, separated
from prose by an empty `//` line. In grouped `var ( ... )` / `type ( ... )` blocks it can
be placed on a single entry, or on the block itself to protect every entry.

##### Declaration placement

Each generated declaration is placed according to this order:

1. **Existing declaration** — a struct, interface, type, function, method, var or const
   that already exists in the output package is merged where it already lives. Existing
   code is never moved.
2. **Explicit `plumber:output`** — new declarations go into the output file (created on
   demand). This also applies to new **methods**, even when their receiver type is
   declared in another file — e.g. the type located by `plumber:context`.
3. **Receiver type's file** — when `plumber:output` is *not* set explicitly (the
   `generated.go` default applies), new methods are appended to the file declaring their
   receiver type.
4. **Default output** — other new declarations go to `generated.go`.

An output provided by a macro or mixin counts as explicit. With an explicit output, a new
method whose receiver type is not declared in the output package (nor generated by the
same template) is rejected, as Go does not allow methods on types from other packages.

```go
// plumber:context "./".Worker
// plumber:shape
// plumber:template worker.accessors
// plumber:mode inplace
// plumber:output worker_accessors.go
```

Here new methods on `Worker` are written to `worker_accessors.go` next to the comment;
the file declaring `Worker` is left untouched (methods that already exist there are
merged in place). When `Worker` lives in another package, add
`relative_to` to the context (see [Output location](#output-location-relative_to)) so the
output, and the merge destination, is that package.

##### Missing target type

If the target type referenced by the merge does not exist in the destination file, the
generated declaration is added to the file named by `plumber:output` (defaulting to
`generated.go`).  When that file does not yet exist in the package it is created with the
correct `package` clause; subsequent runs find the now-existing type and merge into it
normally.

##### Struct fields

Template struct fields are compared against the existing struct by **field name**.  Missing
fields are appended; existing fields are left unchanged (type, tags, and comments are
preserved as-is).

```
Template:                      Existing:                 Result:
type S struct {                type S struct {           type S struct {
    A int                          A string                  A string      ← kept
    B string                       C bool                    C bool        ← kept
}                              }                             B string      ← added
                                                         }
```

##### Functions and methods

Functions and methods are matched by **name only** (receiver type is used to locate
methods on the correct struct, but the receiver variable name is ignored).

| Existing state | Behaviour |
|---|---|
| Function does not exist | Entire declaration is added to the file |
| Function exists with empty body | All template body statements are inserted |
| Function exists with non-empty body | Template statements must appear as an **ordered subsequence** (see body merge below) |

**Parameters** are merged positionally: template parameters must be a prefix of the
existing parameter list.  Extra parameters in the existing function are fine.  Missing
template parameters are appended.

##### Variables

Top-level `var` declarations are matched by **variable name**.  If the variable does not
exist it is added; if it already exists it is skipped entirely.

##### Constants

Constants are matched by **name**. A generated `const` (or `const ( ... )` block) whose
names are all missing is added as a whole. When some names already exist:

- existing constants keep their type and value; only their doc comments are merged;
- missing constants are inserted into the existing block right after the nearest
  preceding generated constant that exists (or before the next one), so the template
  order is kept. A standalone `const X = ...` receiving new entries becomes a
  `const ( ... )` block.

```
Template:                       Existing:                  Result:
const (                         const (                    const (
    ID     Field = "ID"             ID    Field = "ID"         ID     Field = "ID"
    Status Field = "Status"         Title Field = "Title"      Status Field = "Status"  ← added
    Title  Field = "Title"      )                              Title  Field = "Title"
)                                                          )
```

Positional groups (a value uses `iota`, or a line repeats the previous expression) only
receive missing constants **appended at the end**, and only when the existing block
declares exactly the leading template constants in the same order. Anything else is
skipped so the values of existing constants never shift. A block or constant annotated
`@overridden` is left untouched and receives no new constants.

##### Body merge (statement-by-statement)

When a function already has a non-empty body, the template's statements must appear as an
**ordered subsequence** of the existing body.  This means every template statement must be
found in the existing body in the same relative order, but the existing body may contain
additional statements between them.

If a template statement cannot be matched, the merge fails with an error — a "removed
statement" is treated as an intentional user change that the template must not silently
re-introduce.

Statements are matched by a **shallow key** (structural identity), then **deep-merged**
to augment nested expressions:

| Statement type | Match key |
|---|---|
| Assignment (`x := ...`) | LHS expression(s) must match by expression key |
| Expression statement (call) | Call target function name must match |
| Return | Always matches any other return (keyword match) |
| Declaration (`var x ...`) | Variable name(s) must match |
| Switch | Tag expression must match |
| If / For / Range | Same Go statement type (type match) |

##### Deep merge of matched statements

After a statement is matched, its contents are **recursively deep-merged** to ensure
template-required arguments and fields are present:

**Call arguments** — template arguments must all be present in the existing call.
Arguments are compared structurally by expression key.  Extra existing arguments are
preserved; missing template arguments are appended.

```go
// Template:                        Existing:
s.Logger.Info("starting", "svc")    s.Logger.Info("starting")
// Result:
s.Logger.Info("starting", "svc")    // "svc" appended
```

**Composite literals** — template key-value entries must all be present.  Entries are
matched by key name.  Extra existing entries are preserved; missing entries are appended.
Values of matched entries are deep-merged recursively.

```go
// Template:                        Existing:
&Config{                            &Config{
    A: 1,                               A: 1,
    B: 2,                               C: 3,
}                                   }
// Result:
&Config{A: 1, C: 3, B: 2}          // B appended, C preserved
```

Deep merge is **recursive** — it applies at any depth in the AST.  A composite literal
nested inside a call argument inside a return statement will still be augmented.

##### Switch statement case merge

Switch statements are matched by their **tag expression** (the value being switched on).
Once matched, case clauses are merged:

- Each template `case` and `default` clause must be present in the existing switch.
- Cases are matched by their **case expression values** (e.g., `"case1"`, `"case2"`).
  The `default` clause is matched by having an empty case expression list.
- **Missing cases** from the template are inserted after the last matched preceding case,
  preserving the relative order from the template.
- **Extra existing cases** are preserved in place.
- The **body of matched cases** is deep-merged using the same call-argument and
  composite-literal augmentation as function bodies.

```
Template:                  Existing:                Result:
switch s {                 switch s {               switch s {
case "a":                  case "a":                case "a":       ← matched
    foo()                      foo()                    foo()
case "b":                  case "c":                case "b":       ← inserted
    bar()                      baz()                    bar()
default:                   default:                 case "c":       ← preserved
    fallback()                 fallback()                baz()
}                          }                        default:        ← matched
                                                        fallback()
                                                    }
```

---

## Configuration file (`plumber.shape.yaml`)

The config file is passed via `--config` / `-c`.  At the top level it contains:

```yaml
# Pull in additional YAML files (glob patterns supported).
includes:
  - path: plumber.d/*.yaml

# Shape command config.
plumber.shape:
  workingDirs:          # directories to scan for Go source files (default: ["./..."])
    - ./internal/...    # supports standard Go package pattern syntax
    - ./pkg/...
  cacheDir:   ""        # optional cache directory for checked-out git templates

  # ---------- sources ----------
  # Template sources (local or git). These are resolved during template loading.
  sources:
    # local template directory
    - local:
        path: ./templates
        templates:
          - name: plumber.template

    # git-hosted template (sparse-cloned into cacheDir)
    - git:
        repository: https://github.com/example/templates
        ref: main
        # includes: load additional config files from within the git repo
        includes:
          - path: plumber.d/*.yaml
        templates:
          - name: remote.template
            path: scripts/remote.gtpl

  # ---------- templates ----------
  # Inline template content (useful for simple cases).
  templates:
    content:
      - name: plumber.template
        content: |
          // my inline template

  # ---------- macros ----------
  # Macros are named bundles of annotations expanded early (before transformer
  # building), allowing injection of any annotation including entry-point
  # annotations like plumber:derive and plumber:shape.
  # Referenced in Go source with the @<name> syntax.
  macros:
    - plumber.macro:
        name: "@derive"
        doc:
          title: Derive
          description: Derives a new type with an optional output file.
        schema:
          positional:
            type: array
            minItems: 1
            maxItems: 1
            items:
              type: string
              description: Name for the derived type.
          named:
            type: object
            properties:
              file:
                type: string
                description: Output filename for the generated code.
        annotations:
          - name: plumber:derive
            args: ['{{ index .Source.Args 0 }}']
          - name: plumber:output
            args: ['{{ dig "file" "generated.go" .Source.NamedArgs }}']

  # ---------- mixins ----------
  # Mixins are named bundles of modifier annotations that can be referenced
  # with plumber:mixin <name> in source code. They are expanded inside
  # transformer building and can only inject modifier annotations.
  mixins:
    - plumber.mixin:
        name: mixing.model.filtrable
        annotations:
          - name: plumber:filter
            args: [annotation.has, "is:filtrable"]
          - name: plumber:field_wrapper
            args: [model.filter]

    - plumber.mixin:
        name: mixing.model.accessor
        annotations:
          - name: plumber:template
            args: [plumber:object/accessor]
          - name: plumber:output
            args: [generated.go]

  # ---------- type wrappers ----------
  # Wrappers rewrite a field's type during generation, e.g. to wrap with a
  # generic container type based on the field's kind or FQN.
  type:
    wrappers:
      - plumber.wrapper:
          name: model.filter
          expressions:
            - plumber.wrapper_expression:
                # replacement type (fully-qualified)
                type: '"github.com/example/contract".Filtrable'
                matches:
                  - rule: 'fqn:"time".Time'
                  - rule: 'kind:interface'

  # ---------- handlers ----------
  # Handlers are commands executed at the end of the shape run when triggered
  # by plumber:notify annotations. The command is a Go text/template with
  # access to aggregated named arguments from all notifications.
  handlers:
    - plumber.handler:
        name: goverter
        command: "goverter gen {{ .Source.NamedArgs.path | join \" \" }}"

# Inspect command config (used when running plumber inspect with the same file).
plumber.inspect:
  format: json
```

### Config hierarchy and `includes`

When `shape` loads a config file it:

1. Parses the root YAML.
2. Expands every glob listed under `includes[*].path` using `filepath.Glob`.
3. Parses each matched file independently.
4. Merges included configs into the root by **appending**:
   - `plumber.shape.sources`
   - `plumber.shape.templates.content`
   - `plumber.shape.macros`
   - `plumber.shape.mixins`
   - `plumber.shape.type.wrappers`
   - `plumber.shape.handlers`

This allows large projects to split macro, mixin, and wrapper definitions into per-module
files under a `plumber.d/` directory.

```
project/
├── plumber.shape.yaml          ← root, includes plumber.d/*.yaml
└── plumber.d/
    ├── macros.yaml             ← defines shared macros
    ├── mixins.yaml             ← defines shared mixins
    └── wrappers.yaml           ← defines shared wrappers
```

### Git source `includes`

Git sources can declare their own `includes` — glob patterns pointing to YAML config files
within the checked-out repository.  After the repo is sparse-cloned, matching files are
parsed as full shape configs and merged into the running config with the same semantics as
root-level `includes`.

```yaml
sources:
  - git:
      repository: https://github.com/example/templates
      ref: main
      includes:
        - path: plumber.d/*.yaml    # paths relative to the repo root
      templates:
        - name: remote.template
          path: scripts/remote.gtpl
```

This allows shared template repositories to ship their own mixin, macro, and wrapper
definitions alongside the templates.

---

## Output filename templates

The `plumber:output` annotation value is rendered as a Go `text/template`. Values that
contain no `{{` template delimiters are returned verbatim, so plain filenames such as
`merged.go` are unaffected. The template context exposes the source file's identity and
a `suffixed` helper:

| Expression                | Expands to |
|---------------------------|---|
| `{{ .Filename }}`         | Full base filename of the source file, e.g. `model.go` |
| `{{ .Name }}`             | Filename without extension, e.g. `model` |
| `{{ .Ext }}`              | File extension including dot, e.g. `.go` |
| `{{ filename_suffixed "str" }}`    | `<.Name>_str<.Ext>`, e.g. `{{ filename_suffixed "filter" }}` → `model_filter.go` |

Examples:

```
plumber:output {{ filename_suffixed "generated" }}      # model.go → model_generated.go
plumber:output {{ .Name }}_filter{{ .Ext }}     # model.go → model_filter.go
plumber:output {{ .Filename }}.bak              # model.go → model.go.bak
plumber:output merged.go                        # literal — no template
```

---

## Mixins

Mixins are reusable bundles of **modifier annotations** defined in config and referenced
in Go source with `plumber:mixin <name>`.  They are expanded **inside** the
transformer-building stage — after an entry-point annotation (`plumber:shape` or
`plumber:derive`) has created a transformer.  This means mixins can only inject modifier
annotations that a transformer accepts (e.g. `plumber:filter`, `plumber:template`,
`plumber:output`, `plumber:field_wrapper`).

### Defining a mixin

```yaml
mixins:
  - plumber.mixin:
      name: mixing.model.filtrable
      annotations:
        - { name: plumber:filter, args: [annotation.has, "is:filtrable"] }
        - { name: plumber:field_wrapper, args: [model.filter] }
```

### Using a mixin

```go
// plumber:derive
// plumber:name WorkerFilter
// plumber:mixin mixing.model.filtrable
// plumber:output {{ filename_suffixed "generated" }}
type Worker struct {
    // Name
    //
    // is:filtrable
    Name string

    Concurrency int  // not filtrable — excluded by the mixin filter
}
```

When `buildTransformers()` encounters `plumber:mixin mixing.model.filtrable`, it:

1. Looks up the mixin by name in `config.Mixins`.
2. Validates each of the mixin's annotations against the current transformer via `Accepts()`.
3. Adds each annotation to the active transformer.

A single type can reference multiple mixins across different transformer blocks.

---

## Macros

Macros are named bundles of annotations that expand **before** transformer building,
allowing injection of **any** annotation — including entry-point annotations like
`plumber:derive` and `plumber:shape` that create new transformers.  This is the key
difference from mixins, which can only inject modifier annotations.

Macros are referenced in Go source using the `@<name>` syntax.

### Defining a macro

```yaml
macros:
  - plumber.macro:
      name: "@derive"
      annotations:
        - { name: plumber:derive, args: ["MacroDerived"] }
        - { name: plumber:output, args: ['{{ filename_suffixed "generated" }}'] }
```

### Using a macro

```go
// @derive
type Worker struct {
    Name        string
    Concurrency int
}
```

At runtime, `expandMacros()` replaces the `@derive` annotation with `plumber:derive
MacroDerived` + `plumber:output {{ filename_suffixed "generated" }}` on the node before any
transformer building occurs. The result is a `generated` mode derive that produces
`worker_generated.go` containing a `MacroDerived` struct.

### Template expansion

Annotations produced by macros (and mixins) support Go `text/template` syntax,
giving them access to the arguments passed at the call site **and** to the
package the annotation is being expanded in. Templates are evaluated lazily, in
the transformer stage, on a per-annotation basis: an annotation is only
template-expanded if it was implied by another annotation (i.e. its `ImpliedBy`
reference is set, as is the case for every annotation produced by a macro or
mixin invocation). This unifies template support across both macros and mixins.

The template data context exposes:

| Field                | Type                | Description                                                                |
|----------------------|---------------------|----------------------------------------------------------------------------|
| `.Source.Args`       | `[]string`          | Positional arguments from the triggering annotation (macro/mixin)          |
| `.Source.NamedArgs`  | `map[string]any`    | Named arguments (`key=value`) from the triggering annotation; values are strings. Works with sprig `dig` |
| `.Package.Name`      | `string`            | Name of the Go package the annotation is being expanded in                 |
| `.Package.Path`      | `string`            | Import path of the Go package the annotation is being expanded in          |
| `.Type`              | `model.Node`        | The AST node being processed (typically a `*model.Type`). Exposes methods such as `.Type.Name`, `.Type.GetPosition.Filename`, `.Type.GetAnnotations`. |

Templates run with `missingkey=error`, so `{{ .Source.NamedArgs.file }}` fails when the
invocation does not pass `file=`. Use sprig's `dig` to read optional named arguments
with a default:

```yaml
- { name: plumber:output, args: ['{{ dig "file" "generated.go" .Source.NamedArgs }}'] }
```

`dig` looks up one level only — named argument values are plain strings.

#### Defining a macro with templates

```yaml
macros:
  - plumber.macro:
      name: "@tderive"
      annotations:
        - { name: plumber:derive, args: ["{{ index .Source.Args 0 }}"] }
        - { name: plumber:output, args: ["{{ .Source.NamedArgs.file }}"] }
        - { name: plumber:comment, args: ["from {{ .Package.Path }} ({{ .Type.Name }})"] }
```

#### Using a macro with arguments

```go
// @tderive Widget file=generated.go
type Order struct {
    ID    string
    Total int
}
```

This expands to `plumber:derive Widget` + `plumber:output generated.go`, producing a
`Widget` struct derived from `Order`.

Strings that do not contain `{{` are passed through unchanged, so plain literal
annotation values incur no template overhead. Template errors (e.g. referencing a
missing key) cause a hard failure and abort the pipeline.

### Macro content templates (`[[ ]]`)

The `content:` of a macro is rendered as a Go template with the **early delimiters
`[[ ]]`** when the macro is expanded — before the target type is known — and only then
parsed into annotations. This allows `if`/`range` and building annotation values from
params and invocation arguments. `{{ }}` templates are left untouched and expanded later
against the target type, as described above.

| Field | Description |
|---|---|
| `.Params` | Typed params of the invoking comment group (see [Macro params](#macro-params)) |
| `.Source.Args` / `.Source.NamedArgs` | Arguments of the macro invocation (`NamedArgs` works with `dig`) |
| `.Package.Name` / `.Package.Path` | Package where the macro is written |
| `.Type` | The node holding the invocation (the comment group, or the declaration) |

Sprig and plumber generic functions are available. Annotation arguments are split on
whitespace, so a `{{ }}` value containing spaces must be quoted in content
(`` plumber:output `{{ snakecase .Type.Name }}.go` ``); `[[ ]]` is rendered before parsing
and needs no quoting.

### Macro params

Macros can declare typed params. The caller provides them in the **free-floating comment
group** invoking the macro:

```go
// @blue.database.jet.article_bundle
// plumber:param "Table.Model"    type=`"structure:adapter.outbound.database.jet.pgsql.model".Article`
// plumber:param "Table.Revision" type=`"structure:adapter.outbound.database.jet.pgsql.model".ArticleVersioned`
// plumber:param "Entity.Model"   type=`"structure:domain.entity".Article`
// plumber:param "Entity.Filter"  type=`"structure:domain.entity".Filter_Article`
```

```yaml
macros:
  - plumber.macro:
      name: "@blue.database.jet.article_bundle"
      params:
        - { name: Table.Model, required: true, description: Table model }
        - { name: Table.Revision, required: true }
        - { name: Entity.Model, required: true }
        - { name: Entity.Filter, required: true }
```

- Each `type=` FQN (relative `./`, `../` and `structure:` paths supported) must resolve
  to an inspected type; the param value is the `*model.Type`
  (`.Params.Table.Model.Name`, `.Params.Table.Model.Spec.FQN`, `.Struct.Fields`, ...).
- Dotted names are nested: `.Params.Table.Model`, `dig "Table" "Model" nil .Params`.
- Params are available in macro content (`[[ .Params... ]]`), in annotation values
  expanded later (`{{ .Params... }}`) and in render templates (`$.Scope.Params`).
- A missing required param, a param no invoked macro declares (when any of them declares
  params), a duplicate or a malformed type FQN is an error.
- A typed param is an **implicit dependency** of its comment group, like
  `plumber:depends_on`: when the type is not found, the whole group (its macros,
  contexts and transformations) is skipped, not failed. It is retried in later passes of
  the run (see [Cascading passes](#cascading-passes)), so a type generated by another
  transformation unlocks the group in the same run. Groups still unresolved at the end are
  reported as skipped.
- `plumber:param` is only allowed in free-floating comment groups; its position within
  the group does not matter.

### Nested macros

Annotations produced by a macro (its `annotations` list and rendered `content`) may invoke
other macros; they are expanded recursively. Use `[[ ]]` to pass values down — the inner
macro sees the rendered arguments as its `.Source`. Cycles (`@a -> @b -> @a`) and nesting
deeper than 16 levels are errors, and required params are checked for nested macros too.

### Slots

Slots route extra annotations from the caller into a specific place of a macro (e.g. into
one of its nested macros). The macro declares its slots and marks where their annotations
go with `plumber:slot_annotations <name>`; the caller fills them with `plumber:slot <name>`:

```yaml
- plumber.macro:
    name: "@blue.database.jet.article_bundle"
    slots:
      - { name: schema, description: Extra annotations of the table schema }
    content: |
      // plumber:context [[ .Params.Entity.Filter.Spec.FQN ]]
      // @blue.database.jet.entity_query_adapter table=[[ .Params.Table.Model.Name ]]
      // plumber:depends_on [[ .Params.Entity.Filter.Spec.FQN ]]
      // plumber:scope "Adapter" type=[[ .Params.Table.Model.Spec.FQN ]]
      //
      // plumber:context [[ .Params.Table.Model.Spec.FQN ]]
      // @blue.database.jet.schema table=[[ .Params.Table.Model.Name ]]
      // plumber:scope "Domain" type=[[ .Params.Entity.Model.Spec.FQN ]]
      // plumber:slot_annotations schema
      //
      // plumber:context [[ .Params.Table.Revision.Spec.FQN ]]
      // @blue.database.jet.schema_versioned
```

```go
// @blue.database.jet.article_bundle
// plumber:param ...
//
// plumber:slot schema
// plumber:ignore columns
```

Rules:

- A slot section starts at `plumber:slot <name>` and runs up to the next `plumber:slot`,
  the next macro invocation, the next `plumber:context` or the end of the group; it belongs
  to the nearest macro invocation above. Put slot sections last in the caller's group.
- The inserted annotations follow the usual rule and attach to the nearest transformation
  above `plumber:slot_annotations` in the macro body. They stay the caller's annotations
  (no `.Source` of the macro).
- Using a slot the macro does not declare — on either side — is an error. An unfilled slot
  inserts nothing; filling a slot twice appends. `plumber:param` is not allowed in a slot.
- To forward a slot into a nested macro, place `plumber:slot <inner>` followed by
  `plumber:slot_annotations <outer>` right after the nested invocation in the body.
- `plumber:slot` / `plumber:slot_annotations` are only allowed in free-floating comment
  groups.

### Macros vs mixins

| | Macros | Mixins |
|---|---|---|
| Source syntax | `@<name>` | `plumber:mixin <name>` |
| Expansion stage | Before `Walk` (early) | Inside `buildTransformers` (late) |
| Can inject entry-point annotations | Yes | No |
| Config key | `macros` | `mixins` |

### Macro schema definition and validation

Macros can declare a JSON Schema (in YAML form) that describes the positional and named
arguments they accept. When a schema is defined, every invocation of the macro is validated
against it **before** expansion. Invalid arguments produce a hard error that stops the
shape run.

#### Defining a schema

The `schema` field on a macro has two sub-keys — `positional` (for positional args) and
`named` (for `key=value` named args) — each containing a standard JSON Schema definition
written in YAML.

```yaml
macros:
  - plumber.macro:
      name: "@model"
      doc:
        title: Model
        description: Generates a domain model with accessor methods.
      schema:
        positional:
          type: array
          minItems: 1
          maxItems: 2
          items:
            - type: string
              description: Name for the generated model type.
            - type: string
              description: Optional suffix appended to the output filename.
        named:
          type: object
          required:
            - template
          properties:
            template:
              type: string
              description: Template name to use for rendering.
            mode:
              type: string
              description: Code generation mode.
              enum:
                - generated
                - inplace
              default: generated
      annotations:
        - { name: plumber:derive, args: ['{{ index .Source.Args 0 }}'] }
        - { name: plumber:template, args: ['{{ .Source.NamedArgs.template }}'] }
        - { name: plumber:mode, args: ['{{ .Source.NamedArgs.mode | default "generated" }}'] }
```

With the schema above, valid and invalid invocations are:

```go
// Valid: 1 positional arg and required named arg present
// @model Widget template=plumber:object/accessor

// Valid: 2 positional args, mode overridden
// @model Widget filter template=plumber:object/accessor mode=inplace

// Invalid: missing required "template" named arg → hard error
// @model Widget

// Invalid: no positional args (minItems: 1) → hard error
// @model template=plumber:object/accessor

// Invalid: mode is not in enum → hard error
// @model Widget template=plumber:object/accessor mode=append
```

#### Documentation fields

The optional `doc` field provides human-readable metadata for the macro:

```yaml
- plumber.macro:
    name: "@model"
    doc:
      title: Model
      description: >-
        Generates a domain model with accessor methods and optional
        field filtering based on the provided template.
```

| Field | Description |
|---|---|
| `doc.title` | Short display name for the macro. |
| `doc.description` | Longer description of what the macro does and how to use it. |

These fields are informational and used by tooling (e.g. the `shape structure` subcommand
or IDE integrations) to display macro documentation. They do not affect runtime behaviour.

#### Schema features

The schema uses standard [JSON Schema Draft-07](http://json-schema.org/draft-07/schema#)
features, compiled by `github.com/santhosh-tekuri/jsonschema`. Commonly used properties:

**Positional arguments** (`schema.positional`):

| Property | Description |
|---|---|
| `type: array` | Always `array` — positional args are an ordered list. |
| `minItems` | Minimum number of positional args required. |
| `maxItems` | Maximum number of positional args allowed. |
| `items` | Schema for each item. Use a single schema object for homogeneous lists, or a YAML list for per-position schemas (tuple validation). |
| `items[n].type` | Type of the argument (typically `string`). |
| `items[n].description` | Human-readable description of this argument. |
| `items[n].enum` | Restrict the argument to a set of allowed values. |
| `items[n].default` | Default value (informational — not auto-applied). |

**Named arguments** (`schema.named`):

| Property | Description |
|---|---|
| `type: object` | Always `object` — named args are key-value pairs. |
| `required` | List of named arg keys that must be present. |
| `properties` | Schema for each known named arg. |
| `properties.<key>.type` | Type of the value (typically `string`). |
| `properties.<key>.description` | Human-readable description. |
| `properties.<key>.enum` | Restrict to allowed values. |
| `additionalProperties` | Set to `false` to reject unknown keys, or to a schema to validate unknown keys. |
| `oneOf` | Mutually exclusive required groups (e.g. exactly one of `type` or `value`). |

#### Validation pipeline

Schema validation runs at two stages in the shape pipeline:

1. **Macro invocations** — validated **before** macro expansion in `expand.Macros()`.
   Each macro's compiled schema is checked against the invocation annotation's `Args` and
   `NamedArgs` as they appear in the Go source comment. Template strings in the macro's
   child annotations are **not** expanded yet at this stage — only the user-supplied
   invocation arguments are validated.

2. **Option annotations** — validated **after** template expansion in
   `expandTransformations()`. At this point all annotation values are fully resolved
   (template strings have been evaluated). Each annotation is checked against the
   built-in option schemas (defined in `internal/command/shape/defaults/defaults.yaml`)
   and any user-defined option schemas in the `plumber.shape.options` config key.

In both cases, a validation failure returns a hard error that stops the shape run.
The error message includes the annotation name and the specific schema violation.

---

## Queries

The `plumber:query` annotation populates a slice variable with entities (functions, types,
variables) matching a regex pattern within a given scope. Queries run after template
rendering and modify the source file in-place via DST manipulation.

### Annotation syntax

```
plumber:query "<regex>" scope="<scope>" [receiver="<var>"]
```

- **`<regex>`** — Go regular expression matched against entity names.
- **`scope`** (required) — Where to search. Supported forms:
  - `"."` — current package
  - `".TypeName"` — fields/methods of a type in the current package
  - `"./relpath"` — relative package path
  - `"github.com/pkg"` — external package
  - `"github.com/pkg.TypeName"` — type in an external package
- **`receiver`** (optional, required for type-scoped) — variable name to qualify field/method access.

### Package-level variables

```go
// plumber:query "^Init.*" scope="."
var InitFunctions = []func(){}
```

After processing, `InitFunctions` is populated with all exported `func()` entities whose
name matches `^Init.*` in the current package.

### Function-body variables

Queries also work on variables declared inside function and method bodies:

```go
func Setup() {
    // plumber:query "^Init.*" scope="."
    var initFuncs = []func(){}
    for _, f := range initFuncs {
        f()
    }
}
```

The comment annotation is placed directly above the `var` declaration inside the function
body. Only explicit `var` declarations with a composite literal value are supported
(short `:=` declarations are not).

### Type-scoped queries

```go
var r Registry

// plumber:query "^Get.*" scope=".Registry" receiver="r"
var Getters = []func() string{}
```

This populates `Getters` with `r.GetAlpha`, `r.GetBeta`, etc. — all fields/methods of
`Registry` matching `^Get.*` with a compatible `func() string` signature.

### Cross-package queries

```go
// plumber:query "^Init.*" scope="./providers"
var InitFunctions = []func(){}
```

Results from external packages use qualified identifiers (`providers.InitAlpha`) and the
import is automatically managed by the DST restorer.
