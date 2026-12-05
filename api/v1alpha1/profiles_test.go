/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package v1alpha1

import (
	"testing"

	"github.com/google/go-cmp/cmp"
)

const customEmbeddingModel = "custom-model"

// processingStages returns the stages a profile configures, as a pipeline
// leaves them when it sets no options.
func processingStages() []PipelineStage {
	return []PipelineStage{
		{Name: "convert", Type: StageTypeDocumentProcessor},
		{Name: "chunk", Type: StageTypeChunksGenerator, ChunksGeneratorConfig: &ChunksGeneratorConfig{}},
		{Name: "embed", Type: StageTypeVectorEmbeddingsGenerator},
	}
}

func appliedStages(t *testing.T, profile string) []PipelineStage {
	t.Helper()
	stages := processingStages()
	for i := range stages {
		if err := ApplyProfile(profile, &stages[i]); err != nil {
			t.Fatalf("applying %s: %v", profile, err)
		}
	}
	return stages
}

// The expected values are literals so that changing any constant a released
// profile reads fails here, instead of reprocessing every pipeline using it.
func TestApplyProfileNemotronHybridV1IsFrozen(t *testing.T) {
	want := []PipelineStage{
		{Name: "convert", Type: StageTypeDocumentProcessor, DocumentProcessorConfig: &DocumentProcessorConfig{
			DoclingConfig: DoclingConfig{
				Pipeline: "vlm",
				VLMPipelineCustomConfig: &VLMPipelineCustomConfig{
					Model:          "nvidia/Nemotron-3.5-Parse",
					Prompt:         "</s><s><predict_bbox><predict_classes><output_markdown><predict_text_in_pic>",
					ResponseFormat: "nemotron_parse_v3_5",
					Scale:          "2.78",
					MaxSize:        4096,
				},
			},
		}},
		{Name: "chunk", Type: StageTypeChunksGenerator, ChunksGeneratorConfig: &ChunksGeneratorConfig{
			Strategy: "doclingHybridChunker",
			HybridChunkerConfig: HybridChunkerConfig{
				Tokenizer:         "/modelcache/HuggingFaceTB--SmolVLM-256M-Instruct",
				MaxTokens:         2048,
				IncludeRawText:    boolPtr(true),
				UseMarkdownTables: boolPtr(true),
			},
		}},
		{Name: "embed", Type: StageTypeVectorEmbeddingsGenerator, VectorEmbeddingsGeneratorConfig: &VectorEmbeddingsGeneratorConfig{
			ModelName: "nomic-ai/nomic-embed-text-v1.5",
		}},
	}

	if diff := cmp.Diff(want, appliedStages(t, ProfileNemotronHybridV1)); diff != "" {
		t.Errorf("%s changed; add a new profile instead (-want +got):\n%s", ProfileNemotronHybridV1, diff)
	}
}

func TestApplyProfileLegacyChangesNothing(t *testing.T) {
	if diff := cmp.Diff(processingStages(), appliedStages(t, ProfileLegacy)); diff != "" {
		t.Errorf("legacy changed the stages (-want +got):\n%s", diff)
	}
}

func TestApplyProfileKeepsUserSettings(t *testing.T) {
	userStages := func() []PipelineStage {
		return []PipelineStage{
			{Type: StageTypeDocumentProcessor, DocumentProcessorConfig: &DocumentProcessorConfig{
				DoclingConfig: DoclingConfig{Pipeline: PipelineStandard},
			}},
			{Type: StageTypeChunksGenerator, ChunksGeneratorConfig: &ChunksGeneratorConfig{
				Strategy: ChunkingStrategyRecursiveCharacter,
			}},
			{Type: StageTypeChunksGenerator, ChunksGeneratorConfig: &ChunksGeneratorConfig{
				Strategy:            ChunkingStrategyDoclingHybrid,
				HybridChunkerConfig: HybridChunkerConfig{Tokenizer: "/custom/tokenizer", MaxTokens: 512},
			}},
			{Type: StageTypeVectorEmbeddingsGenerator, VectorEmbeddingsGeneratorConfig: &VectorEmbeddingsGeneratorConfig{
				ModelName: customEmbeddingModel,
			}},
		}
	}

	// Only the fields left empty are filled.
	want := userStages()
	want[2].ChunksGeneratorConfig.HybridChunkerConfig.IncludeRawText = boolPtr(true)
	want[2].ChunksGeneratorConfig.HybridChunkerConfig.UseMarkdownTables = boolPtr(true)

	got := userStages()
	for i := range got {
		if err := ApplyProfile(ProfileNemotronHybridV1, &got[i]); err != nil {
			t.Fatalf("applying %s: %v", ProfileNemotronHybridV1, err)
		}
	}

	if diff := cmp.Diff(want, got); diff != "" {
		t.Errorf("user settings were overwritten (-want +got):\n%s", diff)
	}
}

func TestApplyProfileRejectsUnknownProfile(t *testing.T) {
	err := ApplyProfile("nemotron-hybrid-v0", &PipelineStage{})
	if err == nil || err.Error() != `unknown profile "nemotron-hybrid-v0"` {
		t.Errorf("got error %v, want unknown profile", err)
	}
}

func TestValidateProfile(t *testing.T) {
	tests := []struct {
		name    string
		profile string
		mutate  func(stages []PipelineStage)
		wantErr string
	}{
		{
			name:    "the profile's own settings are compatible",
			profile: ProfileNemotronHybridV1,
		},
		{
			name:    "vlm with a text splitter is rejected",
			profile: ProfileNemotronHybridV1,
			mutate: func(stages []PipelineStage) {
				stages[1].ChunksGeneratorConfig.Strategy = ChunkingStrategyRecursiveCharacter
			},
			wantErr: `stage "chunk": the vlm pipeline needs the doclingHybridChunker strategy`,
		},
		{
			name:    "standard conversion may use a text splitter",
			profile: ProfileNemotronHybridV1,
			mutate: func(stages []PipelineStage) {
				stages[0].DocumentProcessorConfig.DoclingConfig.Pipeline = PipelineStandard
				stages[1].ChunksGeneratorConfig.Strategy = ChunkingStrategyRecursiveCharacter
			},
		},
		{
			name:    "chunks larger than the embedding window are rejected",
			profile: ProfileNemotronHybridV1,
			mutate: func(stages []PipelineStage) {
				stages[1].ChunksGeneratorConfig.HybridChunkerConfig.MaxTokens = 4096
			},
			wantErr: `stage "chunk": maxTokens 4096 is over the 2048 the embedding model accepts`,
		},
		{
			name:    "another embedding model is rejected",
			profile: ProfileNemotronHybridV1,
			mutate: func(stages []PipelineStage) {
				stages[2].VectorEmbeddingsGeneratorConfig.ModelName = customEmbeddingModel
			},
			wantErr: `stage "embed": nemotron-hybrid-v1 supports only the nomic-ai/nomic-embed-text-v1.5 embedding model`,
		},
		{
			name:    "legacy accepts any combination",
			profile: ProfileLegacy,
			mutate: func(stages []PipelineStage) {
				stages[1].ChunksGeneratorConfig.Strategy = ChunkingStrategyRecursiveCharacter
				stages[2].VectorEmbeddingsGeneratorConfig.ModelName = customEmbeddingModel
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			stages := appliedStages(t, ProfileNemotronHybridV1)
			if test.mutate != nil {
				test.mutate(stages)
			}

			gotErr := ""
			if err := ValidateProfile(test.profile, stages); err != nil {
				gotErr = err.Error()
			}
			if gotErr != test.wantErr {
				t.Errorf("got error %q, want %q", gotErr, test.wantErr)
			}
		})
	}
}
