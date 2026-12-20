// Package codex implements thinking configuration for Codex (OpenAI Responses API) models.
package codex

import (
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
)

// Applier implements thinking.ProviderApplier for Codex models.
type Applier struct{}

var _ thinking.ProviderDocApplier = (*Applier)(nil)

// NewApplier creates a new Codex thinking applier.
func NewApplier() *Applier {
	return &Applier{}
}

func init() {
	thinking.RegisterProvider("codex", NewApplier())
}

// Apply applies thinking configuration to Codex request body.
func (a *Applier) Apply(body []byte, config thinking.ThinkingConfig, modelInfo *registry.ModelInfo) ([]byte, error) {
	effort, ok := resolveCodexEffort(config, modelInfo)
	if !ok {
		return body, nil
	}
	if len(body) == 0 || !ojson.ValidBytes(body) {
		body = []byte("{}")
	}
	doc := ojson.NewDoc(body)
	if errApply := applyCodexEffortDoc(doc, effort, config.WorkMode); errApply != nil {
		return body, errApply
	}
	return doc.Bytes(), nil
}

// ApplyDoc applies thinking configuration onto doc in place.
func (a *Applier) ApplyDoc(doc *ojson.Doc, config thinking.ThinkingConfig, modelInfo *registry.ModelInfo) error {
	if doc == nil {
		return nil
	}
	effort, ok := resolveCodexEffort(config, modelInfo)
	if !ok {
		return nil
	}
	return applyCodexEffortDoc(doc, effort, config.WorkMode)
}

func applyCodexEffortDoc(doc *ojson.Doc, effort string, mode thinking.WorkMode) error {
	if mode == thinking.WorkModePersistent {
		// The last effort update overrides the baseline on native Responses routes.
		last := ""
		doc.Get("input").ForEach(func(index, item ojson.Result) bool {
			if item.Get("type").String() == "configuration_update" {
				if value := item.Get("reasoning.effort"); value.Type == ojson.String && strings.TrimSpace(value.String()) != "" {
					last = "input." + strconv.FormatInt(index.Int(), 10) + ".reasoning.effort"
				}
			}
			return true
		})
		if last != "" {
			if errSet := doc.Set(last, effort); errSet != nil {
				return errSet
			}
		}
	}
	return doc.Set("reasoning.effort", effort)
}

func resolveCodexEffort(config thinking.ThinkingConfig, modelInfo *registry.ModelInfo) (string, bool) {
	if config.WorkMode == thinking.WorkModePersistent {
		return thinking.CodexPersistentEffort, true
	}
	if thinking.IsUserDefinedModel(modelInfo) {
		switch config.Mode {
		case thinking.ModeLevel:
			if config.Level == "" {
				return "", false
			}
			return string(config.Level), true
		case thinking.ModeNone:
			effort := string(thinking.LevelNone)
			if config.Level != "" {
				effort = string(config.Level)
			}
			return effort, true
		case thinking.ModeAuto:
			return string(thinking.LevelAuto), true
		case thinking.ModeBudget:
			level, ok := thinking.ConvertBudgetToLevel(config.Budget)
			if !ok {
				return "", false
			}
			return level, true
		default:
			return "", false
		}
	}
	if modelInfo.Thinking == nil {
		return "", false
	}
	if config.Mode != thinking.ModeLevel && config.Mode != thinking.ModeNone {
		return "", false
	}
	if config.Mode == thinking.ModeLevel {
		return string(config.Level), true
	}

	effort := ""
	support := modelInfo.Thinking
	if config.Budget == 0 {
		if support.ZeroAllowed || thinking.HasLevel(support.Levels, string(thinking.LevelNone)) {
			effort = string(thinking.LevelNone)
		}
	}
	if effort == "" && config.Level != "" {
		effort = string(config.Level)
	}
	if effort == "" && len(support.Levels) > 0 {
		effort = support.Levels[0]
	}
	if effort == "" {
		return "", false
	}
	return effort, true
}
