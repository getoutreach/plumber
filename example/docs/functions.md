# Shape Functions

## Annotation Value Expansion

Template functions available during annotation value expansion.

### filename_suffixed

Append a suffix to a filename.

**Usage:** `{{ filename_suffixed "suffix" }}`

**Parameters:**

- `string`

**Returns:**

- `string`

### filename_prefixed

Prepend a prefix to a filename.

**Usage:** `{{ filename_prefixed "prefix" }}`

**Parameters:**

- `string`

**Returns:**

- `string`

### path_join

Join multiple path segments together using the context's path resolver.

**Usage:** `{{ path_join "segment1" "segment2" }}`

**Parameters:**

- `...string`

**Returns:**

- `string`
- `error`

### macro_defaults_name

Determine a default name for an output type based on the context's source arguments or input type information.

**Usage:** `{{ macro_defaults_name }}`

**Parameters:**

- `...string`

**Returns:**

- `string`
- `error`

## Shape Template Evaluation

Template functions available during shape template rendering.

### type_wrap

Wrap a type with additional functionality

**Usage:** `{{ type_wrap .Type "WrapperName" }}`

### ignored

Check if a name is in the list of ignored names.

**Usage:** `{{ ignored "name" }}`

### expand_name

Expand a name using the context's expansion rules.

**Usage:** `{{ expand_name "name" }}`

**Parameters:**

- `string`
- `*"github.com/getoutreach/plumber/query/model".Type`

**Returns:**

- `any`

### comment

Wrap a given text into comment lines.

**Usage:** `{{ comment "This is a long comment \n\nthat needs to be wrapped." }}`

**Parameters:**

- `any`

**Returns:**

- `string`

### filter_elements

Filter elements based on certain criteria.The function relies on filters defined using the plumber:filter annotation.

**Usage:** `{{ filter_elements .Elements "criteria" }}`

**Parameters:**

- `any`
- `any`
- `...string`

**Returns:**

- `any`
- `error`

### fields_match

Return the fields of the first set that have a counterpart by name in the second set, preserving the order of the first set. Method "strict" (default when empty) requires identical names. Method "tolerant" compares names normalized to lowercase alphanumerics (UserID, userId, user_id match) and also the name part of struct tags (json:"user_id,omitempty"); tags with value "-" are ignored.

**Usage:** `{{ range $f := fields_match $.Type.Struct.Fields $.Scope.Custom.Target.Struct.Fields "tolerant" }}{{ $f.Name }}{{ end }}`

**Parameters:**

- `[]*"github.com/getoutreach/plumber/query/model".Var`
- `[]*"github.com/getoutreach/plumber/query/model".Var`
- `string`

**Returns:**

- `[]*"github.com/getoutreach/plumber/query/model".Var`
- `error`

### type_resolve

Resolve the declared type (*model.Type) for a type spec, e.g. the type of a struct field, so its struct fields, interface methods or annotations can be inspected. The spec FQN is matched against the types of all inspected packages; pointers and aliases are dereferenced and instantiated generics resolve to their generic declaration (*Foo, Foo[int] -> Foo). Returns nil for basic types, slices, maps, channels and types outside the inspected packages, so use it with "with".

**Usage:** `{{ range $f := $.Type.Struct.Fields }}{{ with $t := type_resolve $f.Type.Spec }}{{ $t.Name }}{{ end }}{{ end }}`

**Parameters:**

- `"github.com/getoutreach/plumber/query/model".TypeSpec`

**Returns:**

- `*"github.com/getoutreach/plumber/query/model".Type`

### receiver

Set the current type in the evaluation context.

**Usage:** `{{ receiver }}`

**Parameters:**

- `any`

**Returns:**

- `string`

### extend

Extend the current scope with additional variables. It is useful for passing multiple variables to a template without having to create a new
struct or map. Usually used in combination with template inclusion for readability and loops to pass loop variable into the included template.

**Usage:** `{{ with $scope := extend $ "Field1" "Value1" "Field2" "Value2" -}}
    {{template "plumber/command/shape/struct/field/method" $scope -}}
{{ end }}`

**Parameters:**

- `any`
- `...any`

**Returns:**

- `any`
- `error`

### file_description

Sets the description comment for the current file. So second code gen pass that is responsible for file header can pick it up and render it as a comment in the generated code.
Example:
```golang

// Description: This file contains generated code for MyType and its methods.

package sample
```

**Usage:** `{{ file_description "This file contains generated code for MyType and its methods." }}`

### file_package_description

Sets the description comment for the current file's package.
Example:
```golang

// Package sample contains generated code for MyType and its methods.
package sample
```

**Usage:** `{{ file_package_description "contains generated code for MyType and its methods." }}`

### file_build_constraint

Sets the build constraint for the current file. So second code gen pass that is responsible for file header can pick it up and render it as a go build constraint.
Several calls combine their expressions with a logical AND. In inplace mode the constraint is declared on the output file of the transformation unless the file already has a build constraint, which is never changed.
Example:
```golang

//go:build !goverter

package sample
```

**Usage:** `{{ file_build_constraint "!goverter" }}`

### comment_wrap

Render text as wrapped comments.

Example:
```golang
// This is a long comment
//
// that needs to be wrapped.
```

**Usage:** `{{ comment_wrap "This is a long comment \n\nthat needs to be wrapped." }}`

**Parameters:**

- `string`

**Returns:**

- `string`

### type

Render a type by given type specification. It takes into account the imports and aliases defined in the current context to render the type in the most concise way possible.

**Usage:** `{{ type .Type.Spec }}`

### type_variadic

Render the type of a variadic argument: the element type of the slice spec prefixed with "..." ([]T -> ...T).
Use it for arguments with .Variadic set (the last argument of a variadic function). Fails for non-slice types.

**Usage:** `{{ if $m.Variadic }}{{ type_variadic $m.Type.Spec }}{{ else }}{{ type $m.Type.Spec }}{{ end }}`

### type_set

Set the current type in the evaluation context. So the methods like type_method_definable can use it.

**Usage:** `{{ type_set "MyType" }}`

### type_method_definable

Check if a method is undefined or defined within same file as the current output.
					It requires function type_set to set the type first.

**Usage:** `{{ type_method_definable "MethodName" }}`

### placeholder

Insert a placeholder in the template so it enables editing within designated area in the output. When generating code with `inplace` mode, the placeholder is not rendered.

**Usage:** `{{ placeholder "placeholder_name" }}`

### fragment_start

Renders a start of a fragment. Fragments are similar to placeholders, but allows redefine bigger areas that might contain placeholders.

**Usage:** `{{ fragment_start "fragment_name" }}`

### fragment_end

Renderers the end of a fragment.

**Usage:** `{{ fragment_end "fragment_name" }}`

### module_import

Schedules a module for import, so in second pass it will be included in the imports section of the generated file. See module function for more details.

**Usage:** `{{ module_import "module_name" }}`

### module_path

Returns the resolved module path without scheduling the module for import.
Use it when you just need to print the module name (e.g. in comments, strings or configuration),
as opposed to module_import / module which register the module in the imports section.

It accepts the same paths as the module function (absolute, relative `../module` or `structure:domain.entity`).

**Usage:** `{{ module_path "structure:domain.entity" }}`

### module

Schedules a module for import, so in second pass it will be included in the imports section of the generated file.
Additionally, it returns a reference to the module that can be used as helper in rendering the module's types.

It can accept:
- absolute path like `github.com/getoutreach/module` or `context`
- relative path like `../module` . The relative path is resolved based on the current output path
- structure path like `structure:domain.entity` that resolves to the module containing the specified structure.

**Usage:** `{{ $entity      := module "structure:domain.entity" -}}
{{ $entity.Ident "TypeName" }}`

### fqn

Crafts the FQN string of a type from a package path and a type name given separately, e.g. `"github.com/getoutreach/api".User`.
The package path is resolved like in `module`: absolute, relative (`./`, `../`, resolved against the package being rendered)
or a structure path (`structure:domain.entity`). Unlike `module` it does not schedule the package for import.
The type name may be a type expression, e.g. `*User` or `[]User`. The result feeds `type_by_fqn`, `fqn_exists` and `fqn_mask`.
An empty package path or type name is an error.

**Usage:** `{{ with type_by_fqn (fqn "structure:domain.entity" "Article") }}{{ .Name }}{{ end }}`

**Parameters:**

- `string`
- `string`

**Returns:**

- `string`
- `error`

### fqn_exists

Reports whether a type with the given FQN is declared in the inspected packages. Returns true or false.
The FQN is parsed like in annotations: relative package paths (`./`, `../`) are resolved against the package being rendered
and structure paths (`structure:domain.entity`) against the configured structures.

It accepts an optional second argument, a mask, that is applied to the type name before the lookup (see `fqn_mask`).
It allows checking whether a type derived from the given one exists, e.g. with mask `%s_Filter` the FQN
`github.com/getoutreach/api.User` is looked up as `github.com/getoutreach/api.User_Filter`. An empty mask is ignored.

Only declared types match, so pointers, slices and instantiated generics never do. More than one mask or an empty FQN is an error.

**Usage:** `{{ if fqn_exists .Type.Spec.FQN "%s_Filter" }}// User_Filter already exists{{ end }}`

**Parameters:**

- `string`
- `...string`

**Returns:**

- `bool`
- `error`

### type_by_fqn

Returns the declared type (*model.Type) with the given FQN from the inspected packages, so its struct fields, interface methods
or annotations can be inspected, or nil when there is no such type; use it with `with` or `if`.
The FQN is parsed like in `fqn_exists`: relative package paths (`./`, `../`) are resolved against the package being rendered
and structure paths (`structure:domain.entity`) against the configured structures. It accepts the same optional second
argument, a mask (see `fqn_mask`), applied to the type name before the lookup, so a type derived from the given one can be
resolved, e.g. with mask `%s_Filter` the FQN `github.com/getoutreach/api.User` is looked up as `github.com/getoutreach/api.User_Filter`.

Only declared types match, so pointers, slices and instantiated generics never do (see `type_resolve` for those).
More than one mask or an empty FQN is an error.

**Usage:** `{{ with $f := type_by_fqn .Type.Spec.FQN "%s_Filter" }}{{ range $f.Struct.Fields }}{{ .Name }};{{ end }}{{ end }}`

**Parameters:**

- `string`
- `...string`

**Returns:**

- `*"github.com/getoutreach/plumber/query/model".Type`
- `error`

### annotation

Get the annotation with the specified name from an object.

**Usage:** `{{ annotation .Type "annotation_name" }}`

**Parameters:**

- `any`
- `string`

**Returns:**

- `*"github.com/getoutreach/plumber/query/model".Annotation`

### annotation_value

Get the value of an annotation with the specified name from an object.

**Usage:** `{{ annotation_value .Type "annotation_name" }}`

**Parameters:**

- `any`
- `string`

**Returns:**

- `string`

### fqn_mask

Derive new FQN from given and mask that will change the name of the type but keep the same package and import path.
It is useful for rendering types that are related to each other and should be placed in the same package, like filters, parameters, results etc.

For example, if you have a type `User` with FQN `github.com/getoutreach/api.User`
and you want to render a filter type for it, you can use mask `%s_Filter` to get FQN `github.com/getoutreach/api.User_Filter` for the filter type.

**Usage:** `{{ fqn_mask .Type.Spec "%s_Filter" }}`

**Parameters:**

- `"github.com/getoutreach/plumber/query/model".TypeSpec`
- `string`

**Returns:**

- `string`
- `error`

