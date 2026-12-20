package musecode

import (
	"strings"
	"time"
)

type resolvedRoute struct {
	metadataModelID  string
	ownedBy          string
	modelType        string
	displayName      string
	description      string
	created          int64
	inputModalities  []string
	outputModalities []string
	isHidden         bool
	contextLimit     int
	outputLimit      int
	reasoningLevels  []string
}

func buildModelEntry(input ModelInput, availableIDs map[string]struct{}) ModelEntry {
	routes := input.Routes
	if len(routes) == 0 {
		routes = []ModelRoute{input.route("")}
	}
	resolved := resolveSingleRoute(input.ID, routes[0])
	nonText := resolved.nonTextOutput()
	for _, raw := range routes[1:] {
		next := resolveSingleRoute(input.ID, raw)
		if len(nonText) == 0 {
			nonText = next.nonTextOutput()
		}
		resolved.merge(next)
	}
	resolved.applyDefaults(input, nonText)
	return resolved.modelEntry(input.ID, availableIDs)
}

// Every slice is already normalized and owned by resolveSingleRoute.
// Descriptive fields use the first available value, but a canonical name
// requires agreement and clients may rely only on shared capabilities.
func (r *resolvedRoute) merge(next resolvedRoute) {
	if !strings.EqualFold(r.metadataModelID, next.metadataModelID) {
		r.metadataModelID = ""
	}
	if r.created <= 0 && next.created > 0 {
		r.created = next.created
	}
	if r.ownedBy == "" {
		r.ownedBy = next.ownedBy
	}
	if r.modelType == "" {
		r.modelType = next.modelType
	}
	if r.displayName == "" {
		r.displayName = next.displayName
	}
	if r.description == "" {
		r.description = next.description
	}
	r.inputModalities = intersectStringSlices(r.inputModalities, next.inputModalities)
	r.outputModalities = intersectStringSlices(r.outputModalities, next.outputModalities)
	r.reasoningLevels = intersectStringSlices(r.reasoningLevels, next.reasoningLevels)
	r.contextLimit = minPositive(r.contextLimit, next.contextLimit)
	r.outputLimit = minPositive(r.outputLimit, next.outputLimit)
}

func (r *resolvedRoute) nonTextOutput() []string {
	if containsModality(r.outputModalities, "text") {
		return nil
	}
	return r.outputModalities
}

func (r *resolvedRoute) applyDefaults(input ModelInput, nonText []string) {
	if r.created <= 0 {
		r.created = input.Created
	}
	if r.ownedBy == "" {
		r.ownedBy = strings.TrimSpace(input.OwnedBy)
	}
	if r.modelType == "" {
		r.modelType = strings.TrimSpace(input.Type)
	}
	if r.ownedBy == "" {
		r.ownedBy = inferOwnedBy(input.ID, r.metadataModelID, r.modelType, "")
	}
	if r.displayName == "" {
		r.displayName = strings.TrimSpace(input.DisplayName)
	}
	if r.displayName == "" {
		r.displayName = input.ID
	}
	if r.description == "" {
		r.description = strings.TrimSpace(input.Description)
	}
	if len(r.inputModalities) == 0 {
		r.inputModalities = []string{"text"}
	}
	// Preserve the existing hidden-model wire format for disjoint outputs.
	if len(r.outputModalities) == 0 {
		r.outputModalities = nonText
		if len(r.outputModalities) == 0 {
			r.outputModalities = []string{"image"}
		}
	}
	r.isHidden = !containsModality(r.outputModalities, "text")
	if r.isHidden {
		r.reasoningLevels = nil
	}
}

func (r resolvedRoute) modelEntry(id string, availableIDs map[string]struct{}) ModelEntry {
	var description *string
	if r.description != "" {
		v := r.description
		description = &v
	}
	toolCall := !r.isHidden
	attachment := hasNonTextModality(r.inputModalities)
	family := inferFamily(id, r.metadataModelID, r.ownedBy, r.modelType, r.isHidden)

	releaseDate := ""
	if r.created > 0 {
		releaseDate = time.Unix(r.created, 0).UTC().Format("2006-01-02")
	}

	var limit *Limits
	if r.contextLimit > 0 || r.outputLimit > 0 {
		limit = &Limits{
			Context: r.contextLimit,
			Output:  r.outputLimit,
		}
	}

	reasoning := len(r.reasoningLevels) > 0
	temperature := !reasoning && !r.isHidden

	var variants map[string]EffortVariant
	var options Options
	if reasoning {
		variants = make(map[string]EffortVariant, len(r.reasoningLevels))
		for _, level := range r.reasoningLevels {
			variants[level] = EffortVariant{ReasoningEffort: level}
		}
		defaultEffort := selectDefaultEffort(r.reasoningLevels, family)
		options = Options{
			ReasoningEffort: defaultEffort,
			ForceReasoning:  true,
			Include:         []string{"reasoning.encrypted_content"},
		}
		if family == "avocado" {
			defaultTemp := 0.9
			defaultTopP := 0.9
			options.Temperature = &defaultTemp
			options.TopP = &defaultTopP
		}
	}

	backgroundAgentModel := ""
	if strings.HasPrefix(strings.ToLower(id), "muse-wonder-") {
		if _, exists := availableIDs["muse-spark-1.3"]; exists {
			backgroundAgentModel = "muse-spark-1.3"
		}
	}

	return ModelEntry{
		ID:      id,
		Object:  "model",
		Created: r.created,
		OwnedBy: r.ownedBy,
		Metadata: ModelMetadata{
			MuseCode: MuseCodeMetadata{
				Name:                 r.displayName,
				Family:               family,
				ReleaseDate:          releaseDate,
				IsHidden:             r.isHidden,
				Attachment:           attachment,
				Reasoning:            reasoning,
				Temperature:          temperature,
				ToolCall:             toolCall,
				Modalities:           Modalities{Input: r.inputModalities, Output: r.outputModalities},
				Limit:                limit,
				Options:              options,
				Variants:             variants,
				Description:          description,
				BackgroundAgentModel: backgroundAgentModel,
			},
		},
	}
}
