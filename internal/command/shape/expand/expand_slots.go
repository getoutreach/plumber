// Copyright 2026 Outreach Corporation. All Rights Reserved.

// Description: This file implements macro slots: routing caller annotations (plumber:slot <name>)
// into the positions marked by plumber:slot_annotations <name> in the macro body.

package expand

import (
	"fmt"
	"strings"

	"github.com/getoutreach/plumber/internal/command/shape/config"
	"github.com/getoutreach/plumber/internal/command/shape/contract"
	"github.com/getoutreach/plumber/query/model"
	"github.com/samber/lo"
)

// macroSlots maps a slot name to the caller annotations routed into it.
type macroSlots map[string]model.Annotations

// collectSlots removes the slot sections from annotations and returns them keyed by
// the index (in the returned list) of the macro invocation they belong to. A slot
// section starts with plumber:slot <name> and runs up to the next plumber:slot, the
// next macro invocation, the next plumber:context or the end of the list; it belongs
// to the nearest macro invocation above it. plumber:param is not allowed in slots.
func collectSlots(
	annotations model.Annotations, macroMap map[string]*config.PlumberMacroConfig,
) (model.Annotations, map[int]macroSlots, error) {
	var (
		out      model.Annotations
		slots    = map[int]macroSlots{}
		lastCall = -1
		current  = ""
	)
	for _, a := range annotations {
		if a.Name == contract.OptionSlot {
			if len(a.Args) != 1 || strings.TrimSpace(a.Args[0]) == "" {
				return nil, nil, fmt.Errorf("%s requires exactly one slot name", contract.OptionSlot)
			}
			if lastCall < 0 {
				return nil, nil, fmt.Errorf("%s %s has no macro invocation above it", contract.OptionSlot, a.Args[0])
			}
			current = a.Args[0]
			if slots[lastCall] == nil {
				slots[lastCall] = macroSlots{}
			}
			if _, ok := slots[lastCall][current]; !ok {
				slots[lastCall][current] = model.Annotations{}
			}
			continue
		}
		if _, isMacro := macroMap[a.Name]; isMacro {
			current = ""
			out = append(out, a)
			lastCall = len(out) - 1
			continue
		}
		if current != "" && a.Name == contract.OptionContext {
			// A context starts a new segment and therefore ends the slot section.
			current = ""
		}
		if current != "" {
			if a.Name == contract.OptionParam {
				return nil, nil, fmt.Errorf("%s is not allowed in %s %s", a.Name, contract.OptionSlot, current)
			}
			slots[lastCall][current] = append(slots[lastCall][current], a)
			continue
		}
		out = append(out, a)
	}
	return out, slots, nil
}

// validateSlots checks that every slot filled by the caller is declared by the macro.
func validateSlots(macro *config.PlumberMacroConfig, slots macroSlots) error {
	for name := range slots {
		if !macroDeclaresSlot(macro, name) {
			return fmt.Errorf("macro %q has no slot %q (declared: %s)", macro.Name, name, declaredSlots(macro))
		}
	}
	return nil
}

// fillSlots replaces every plumber:slot_annotations <name> in the macro body with the
// caller annotations of the slot (nothing when the slot was not filled). Using a slot
// not declared by the macro is an error.
func fillSlots(macro *config.PlumberMacroConfig, body model.Annotations, slots macroSlots) (model.Annotations, error) {
	var out model.Annotations
	for _, a := range body {
		if a.Name != contract.OptionSlotAnnotations {
			out = append(out, a)
			continue
		}
		if len(a.Args) != 1 {
			return nil, fmt.Errorf("macro %q: %s requires exactly one slot name", macro.Name, contract.OptionSlotAnnotations)
		}
		name := a.Args[0]
		if !macroDeclaresSlot(macro, name) {
			return nil, fmt.Errorf("macro %q: %s %s uses an undeclared slot (declared: %s)",
				macro.Name, contract.OptionSlotAnnotations, name, declaredSlots(macro))
		}
		out = append(out, slots[name]...)
	}
	return out, nil
}

// macroDeclaresSlot reports whether the macro declares the named slot.
func macroDeclaresSlot(macro *config.PlumberMacroConfig, name string) bool {
	return lo.ContainsBy(macro.Slots, func(s config.MacroSlotConfig) bool { return s.Name == name })
}

// declaredSlots lists the slot names declared by the macro.
func declaredSlots(macro *config.PlumberMacroConfig) string {
	if len(macro.Slots) == 0 {
		return "none"
	}
	return strings.Join(lo.Map(macro.Slots, func(s config.MacroSlotConfig, _ int) string { return s.Name }), ", ")
}
