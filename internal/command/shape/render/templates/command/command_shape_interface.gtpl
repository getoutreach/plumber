{{ define "plumber/command/shape/interface/method/forward" -}}
    {{ with .Scope.Method.Results }}{{ template "plumber/command/shape/interface/method/call/arguments" . }} = {{ end -}}
    {{ .Scope.Ident }}.{{ .Scope.Method.Name }}(
        {{- with .Scope.Method.Args }}
        {{ template "plumber/command/shape/interface/method/call/arguments" . }},
        {{- end }}
    )
{{end}}

{{define "plumber/command/shape/interface/method/call/arguments" -}}
    {{ range $i, $m := . -}}
    {{ if ne $i 0 }}, {{ end -}}{{ coalesce $m.Name $m.FallbackName }}{{ if $m.Variadic }}...{{ end }}
    {{- end -}}
{{end}}

{{define "plumber/command/shape/interface/struct"}}
{{end}}
{{define "plumber/command/shape/interface/initializer/body"}}
{{end}}
{{define "plumber/command/shape/interface/initializer/params"}}
{{end}}

{{define "plumber/command/shape/interface/methods/extra" -}}
{{end}}


{{define "plumber/command/shape/interface/method/body"}}
    return
{{end}}
{{define "plumber/command/shape/interface/method/params"}}
    {{ range $i, $m := $.Scope.Method.Args -}}
    {{ coalesce $m.Name $m.FallbackName }} {{ if $m.Variadic }}{{ type_variadic $m.Type.Spec }}{{ else }}{{ type $m.Type.Spec }}{{ end }},
    {{- end }}
{{end}}
{{define "plumber/command/shape/interface/method/results"}}
    {{ range $i, $m := $.Scope.Method.Results -}}
    {{ coalesce $m.Name $m.FallbackName }} {{ type $m.Type.Spec }},
    {{- end }}
{{end}}
{{define "plumber/command/shape/interface/methods"}}
{{ range $m := $.Type.Interface.Methods }}
    {{ with $scope := extend $ "Method" $m -}}
        {{ if type_method_definable $m.Name -}}
        {{template "plumber/command/shape/interface/method" $scope -}}{{- end -}}
        {{ end }}
    {{ end }}
{{ end }}

{{define "plumber/command/shape/interface/method/comment"}}
{{ end }}

{{define "plumber/command/shape/interface/method"}}
    {{ template "plumber/command/shape/interface/method/comment" $ -}}
    func ({{ $.Scope.Receiver }} *{{ $.Scope.Name }}) {{ $.Scope.Method.Name }}(
        {{ template "plumber/command/shape/interface/method/params" $ -}}
    ) (
        {{ template "plumber/command/shape/interface/method/results" $ -}}
    ) {
        {{ template "plumber/command/shape/interface/method/body" $ -}}
    }
{{end}}

{{ define "plumber/command/shape/interface" }}
{{ template "plumber/command/shape/comment/shaped" $ -}}
{{ comment $.Scope.Subject -}}
{{ fragment_start "struct" ($.Scope.Name) -}}
{{ type_set $.Scope.Name -}}
type {{ $.Scope.Name }} struct {
{{ template "plumber/command/shape/interface/struct" $ -}}
}

// New{{ $.Scope.Name }} creates a new instance of {{ $.Scope.Name }}.
func New{{ $.Scope.Name }}(
    {{ template "plumber/command/shape/interface/initializer/params" $ -}}
) *{{ $.Scope.Name }} {
	return &{{ $.Scope.Name }}{
        {{ template "plumber/command/shape/interface/initializer/body" $ -}}
    }
}
{{ fragment_end }}
{{ with $scope := extend $ "Receiver" (receiver $.Scope.Subject) -}}
    {{ template "plumber/command/shape/interface/methods" $scope -}}
    {{ template "plumber/command/shape/interface/methods/extra" $scope -}}
{{end}}
{{end}}

