// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file defines configuration types for the shape command including template, mixin, wrapper, and include settings.

package shape

import (
	"github.com/getoutreach/plumber/internal/command/inspect"
	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/template"
)

// FileConfig represents the overall configuration for the shape command,
// including settings for templates, mixins, wrappers, and includes.
type FileConfig struct {
	Shape    Config                 `yaml:"plumber.shape"`
	Inspect  inspect.FileConfig     `yaml:"plumber.inspect"`
	Includes []config.IncludeConfig `yaml:"includes,omitempty"`
}

// Config holds specific configuration options for the shape command, such as working directory,
// cache directory, template sources, mixins, and type wrappers.
type Config struct {
	WorkingDirs []string `yaml:"workingDirs,omitempty"`
	// MaxPasses limits the passes of the shape cascade: transformations skipped because a
	// plumber:depends_on dependency (or plumber:context target) did not exist are retried
	// after re-inspecting the generated code. 0 selects the default (5); 1 disables the
	// cascade.
	MaxPasses int `yaml:"maxPasses,omitempty"`

	StructureConfig      config.StructureConfig              `yaml:"structure,omitempty"`
	StructureDefinitions *config.StructureDefinitions        `yaml:"-"`
	CacheDir             string                              `yaml:"cacheDir,omitempty"`
	Sources              []*template.SourceConfig            `yaml:"sources,omitempty"`
	Templates            template.TemplatesFileConfig        `yaml:"templates,omitempty"`
	Macros               []config.MacroConfig                `yaml:"macros,omitempty"`
	Mixins               []config.MixinConfig                `yaml:"mixins,omitempty"`
	Matchers             []config.MatcherConfig              `yaml:"matchers,omitempty"`
	Type                 config.TypeConfig                   `yaml:"type,omitempty"`
	Structures           []*config.StructureDefinitionConfig `yaml:"structures,omitempty"`
	Handlers             []config.HandlerConfig              `yaml:"handlers,omitempty"`
	// Options is a list of annotation schema configurations that can be referenced by macros or other configuration elements,
	Options []config.AnnotationSchemaConfig `yaml:"options,omitempty"`
	Target  *config.TargetConfig            `yaml:"-"`
	// ExternalSkills lists skill directories resolved from git sources during
	// checkout. Populated by checkoutAndMergeIncludes; consumed by the skills
	// install/list commands.
	ExternalSkills []template.GitSkillResult `yaml:"-"`
	Interactive    bool                      `yaml:"-"`
}

func (c *FileConfig) Merge(includes ...*FileConfig) {
	for _, include := range includes {
		c.Shape.MergeShape(&include.Shape, false)
	}
}

// MergeShape merges another Config into this one, appending sources, templates, mixins, matchers, and wrappers.
func (c *Config) MergeShape(other *Config, initial bool) {
	c.Sources = append(c.Sources, other.Sources...)
	c.Templates.Content = append(c.Templates.Content, other.Templates.Content...)
	c.Templates.Global = append(c.Templates.Global, other.Templates.Global...)
	c.Macros = append(c.Macros, other.Macros...)
	c.Mixins = append(c.Mixins, other.Mixins...)
	c.Matchers = append(c.Matchers, other.Matchers...)
	c.Type.Wrappers = append(c.Type.Wrappers, other.Type.Wrappers...)
	c.Structures = append(c.Structures, other.Structures...)
	c.Options = append(c.Options, other.Options...)
	if initial {
		c.StructureConfig = other.StructureConfig
		c.WorkingDirs = append(c.WorkingDirs, other.WorkingDirs...)
		c.MaxPasses = other.MaxPasses
		c.Handlers = append(c.Handlers, other.Handlers...)
	}
	// Note: Handler configs are not merged due to security implications of executing arbitrary commands
}
