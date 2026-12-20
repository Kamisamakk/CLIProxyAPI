package helps

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/thinking"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

// CodexPersistentTurn holds the mode chosen for one execution attempt. The
// original model, SDK payload and auth metadata stay intact for retries.
type CodexPersistentTurn struct {
	template  registry.CodexPersistentTemplate
	sdk       bool
	deadline  time.Time
	callScope string
	started   time.Time
}

// ApplyCodexRequestThinkingDoc resolves SDK settings before unsupported
// configuration updates can be collapsed. Developer messages are added later,
// after history replay and before the final payload rules.
func ApplyCodexRequestThinkingDoc(ctx context.Context, doc *ojson.Doc, req cliproxyexecutor.Request, opts cliproxyexecutor.Options, to sdktranslator.Format, codexBackend, updatesChanged bool) (*CodexPersistentTurn, error) {
	model := thinking.ParseSuffix(req.Model)
	mode := model.WorkMode()
	var sdk sdkPersistentSettings
	if opts.SourceFormat == sdktranslator.FormatOpenAIResponse || opts.SourceFormat == sdktranslator.FormatCodex {
		if codexBackend {
			var err error
			sdk, err = translateSDKPersistentDoc(doc)
			if err != nil {
				return nil, err
			}
			if sdk.active && !model.HasSuffix {
				mode = thinking.WorkModePersistent
			}
			updatesChanged = updatesChanged || sdk.seen
		}
		// The Codex client can turn Persistent off partway through a session.
		// A pinned alias must not re-enable it or interfere with incremental input.
		if model.WorkMode() != "" && !sdk.active && (opts.SourceFormat == sdktranslator.FormatCodex ||
			cliproxyauth.IsCodexClientRequest(ctx, opts.Headers) || IsNativeCodexRequest(req.Payload, opts) ||
			hasNativePersistentInstructions(doc.Get("input")) || (!codexBackend && hasSDKPersistentSettings(doc))) {
			mode = ""
			req.Model = model.ModelName
		}
	}
	if mode == "" {
		return nil, ApplyRequestThinkingDoc(doc, req, opts, opts.SourceFormat.String(), to.String(), "codex", updatesChanged)
	}

	slug := model.ModelName
	info, bound := cliproxyauth.ResolvedModelInfo(req)
	if !bound {
		info = registry.LookupModelInfo(slug, "codex")
	}
	if err := thinking.ApplyWorkModeDoc(doc, mode, info, opts.SourceFormat.String(), "codex", "codex"); err != nil {
		return nil, err
	}
	if info != nil && strings.TrimSpace(info.MetadataModelID) != "" {
		slug = thinking.ParseSuffix(info.MetadataModelID).ModelName
	}
	template, ok := registry.CodexClientPersistentTemplate(slug)
	if !ok {
		return nil, thinking.NewThinkingErrorWithModel(thinking.ErrThinkingNotSupported, "persistent mode requires a complete Codex client template for this model", model.ModelName)
	}
	if sdk.active {
		// The Responses API has a fixed turn budget, including tool wait time.
		template.Budget = 24 * time.Hour
		template.RefreshInterval = 0
	}
	return &CodexPersistentTurn{template: template, sdk: sdk.active, deadline: sdk.deadline}, nil
}

type sdkPersistentSettings struct {
	seen, active bool
	deadline     time.Time
}

const sdkPersistentPath = "reasoning.experimental.persistent"

func hasSDKPersistentSettings(doc *ojson.Doc) bool {
	if doc.Get(sdkPersistentPath).Exists() {
		return true
	}
	input := doc.Get("input")
	if !input.IsArray() || !strings.Contains(input.Raw, "configuration_update") {
		return false
	}
	found := false
	input.ForEach(func(_, item ojson.Result) bool {
		found = item.Get("type").String() == "configuration_update" && item.Get(sdkPersistentPath).Exists()
		return !found
	})
	return found
}

// Only consume SDK-owned fields. A function named "clock" is a client tool.
func translateSDKPersistentDoc(doc *ojson.Doc) (sdkPersistentSettings, error) {
	var settings sdkPersistentSettings
	// Replayed SDK history can outlive the SDK setting after a mode switch.
	if !hasSDKPersistentSettings(doc) && !strings.Contains(doc.Get("input").Raw, "reasoning_deadline") {
		return settings, nil
	}
	if err := settings.applySetting(doc, ""); err != nil {
		return settings, err
	}
	var remove []int
	var deadline ojson.Result
	for i, item := range doc.Get("input").Array() {
		switch item.Get("type").String() {
		case "configuration_update":
			if err := settings.applySetting(doc, "input."+strconv.Itoa(i)+"."); err != nil {
				return settings, err
			}
		case "clock_call", "clock_call_output":
			remove = append(remove, i)
		case "reasoning_deadline":
			deadline = item
			remove = append(remove, i)
		default:
			if isPersistentFinalAnswer(item) {
				deadline = ojson.Result{}
			}
		}
	}
	if settings.active && deadline.Exists() {
		cutoff, err := time.Parse(time.RFC3339, deadline.Get("deadline").String())
		if _, offset := cutoff.Zone(); err != nil || offset != 0 {
			return settings, thinking.NewThinkingError(thinking.ErrBudgetOutOfRange, "reasoning_deadline.deadline must be a UTC RFC 3339 timestamp")
		}
		settings.deadline = cutoff
	}
	for i := len(remove) - 1; i >= 0; i-- {
		if err := doc.Delete("input." + strconv.Itoa(remove[i])); err != nil {
			return settings, err
		}
	}

	if !settings.seen && len(remove) == 0 {
		return settings, nil
	}
	foundClock, err := stripHostedClock(doc, "tools")
	if err != nil {
		return settings, err
	}
	if settings.active && !foundClock {
		return settings, thinking.NewThinkingError(thinking.ErrThinkingNotSupported, "persistent reasoning requires a clock tool")
	}
	choice := doc.Get("tool_choice")
	removeChoice := choice.Get("type").String() == "clock" || (choice.String() == "required" && doc.Get("tools.#").Int() == 0)
	if choice.Get("type").String() == "allowed_tools" {
		changed, errChoice := stripHostedClock(doc, "tool_choice.tools")
		if errChoice != nil {
			return settings, errChoice
		}
		removeChoice = changed && doc.Get("tool_choice.tools.#").Int() == 0
	}
	if removeChoice {
		return settings, doc.Delete("tool_choice")
	}
	return settings, nil
}

func stripHostedClock(doc *ojson.Doc, path string) (bool, error) {
	tools := doc.Get(path)
	if !tools.IsArray() {
		return false, nil
	}
	found := false
	items := tools.Array()
	for i := len(items) - 1; i >= 0; i-- {
		if items[i].Get("type").String() == "clock" {
			found = true
			if err := doc.Delete(path + "." + strconv.Itoa(i)); err != nil {
				return false, err
			}
		}
	}
	return found, nil
}

func (s *sdkPersistentSettings) applySetting(doc *ojson.Doc, prefix string) error {
	persistent := doc.Get(prefix + sdkPersistentPath)
	effort := doc.Get(prefix + "reasoning.effort")
	if !persistent.Exists() {
		if effort.Type == ojson.String && strings.TrimSpace(effort.String()) != "" {
			s.active = false
		}
		return nil
	}
	if persistent.Get("deadline").String() != "24h" {
		return thinking.NewThinkingError(thinking.ErrBudgetOutOfRange, "reasoning.experimental.persistent.deadline must be 24h")
	}
	if effort.Exists() && effort.Type != ojson.Null {
		return thinking.NewThinkingError(thinking.ErrLevelNotSupported, "omit reasoning.effort or set it to null when enabling persistent reasoning")
	}
	s.seen, s.active = true, true
	if err := doc.Delete(prefix + sdkPersistentPath); err != nil {
		return err
	}
	if len(doc.Get(prefix+"reasoning.experimental").Map()) == 0 {
		if err := doc.Delete(prefix + "reasoning.experimental"); err != nil {
			return err
		}
	}
	// Keep the update at its original position, including any sibling text
	// settings. A later explicit effort supersedes this activation.
	return doc.Set(prefix+"reasoning.effort", thinking.CodexPersistentEffort)
}
