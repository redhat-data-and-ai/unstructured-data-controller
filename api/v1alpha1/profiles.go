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
	"errors"
	"fmt"
)

// ProfileLabel selects the profile an UnstructuredDataPipeline runs: a named,
// compatible combination of stage settings. A released profile is never
// modified, since that would reprocess every pipeline using it.
const ProfileLabel = "operator.dataverse.redhat.com/profile"

const (
	// ProfileLegacy adds no settings, so each stage uses its own defaults.
	ProfileLegacy = "legacy"
	// ProfileNemotronHybridV1 converts with Nemotron Parse and chunks with
	// docling's hybrid chunker.
	ProfileNemotronHybridV1 = "nemotron-hybrid-v1"
	// LatestProfile is assigned to a pipeline created without a profile.
	LatestProfile = ProfileLegacy

	// A local path, because a tokenizer name is downloaded and a failed
	// download returns zero chunks without an error.
	nemotronHybridTokenizer = "/modelcache/HuggingFaceTB--SmolVLM-256M-Instruct"
)

// ApplyProfile sets the stage fields the profile defines that are still
// empty. It returns an error for an unknown profile.
func ApplyProfile(profile string, stage *PipelineStage) error {
	switch profile {
	case ProfileLegacy:
		return nil
	case ProfileNemotronHybridV1:
		applyNemotronHybridV1(stage)
		return nil
	default:
		return fmt.Errorf("unknown profile %q", profile)
	}
}

// ValidateProfile reports the stage settings the profile does not support.
// Profiles without rules, such as legacy, accept any combination.
func ValidateProfile(profile string, stages []PipelineStage) error {
	switch profile {
	case ProfileNemotronHybridV1:
		return validateNemotronHybridV1(stages)
	default:
		return nil
	}
}

func applyNemotronHybridV1(stage *PipelineStage) {
	switch stage.Type {
	case StageTypeDocumentProcessor:
		if stage.DocumentProcessorConfig == nil {
			stage.DocumentProcessorConfig = &DocumentProcessorConfig{}
		}
		doclingConfig := &stage.DocumentProcessorConfig.DoclingConfig
		if doclingConfig.Pipeline == "" {
			doclingConfig.Pipeline = PipelineVLM
		}
		// Written out rather than left to SetDefaults, so a change to the
		// model catalogue cannot alter a released profile.
		if doclingConfig.Pipeline == PipelineVLM && doclingConfig.VLMPipelineCustomConfig == nil {
			vlmConfig := vlmModelDefaults[VLMModelNemotronParse]
			vlmConfig.Model = VLMModelNemotronParse
			doclingConfig.VLMPipelineCustomConfig = &vlmConfig
		}
	case StageTypeChunksGenerator:
		if stage.ChunksGeneratorConfig == nil {
			stage.ChunksGeneratorConfig = &ChunksGeneratorConfig{}
		}
		if stage.ChunksGeneratorConfig.Strategy == "" {
			stage.ChunksGeneratorConfig.Strategy = ChunkingStrategyDoclingHybrid
		}
		if stage.ChunksGeneratorConfig.Strategy == ChunkingStrategyDoclingHybrid {
			hybrid := &stage.ChunksGeneratorConfig.HybridChunkerConfig
			if hybrid.Tokenizer == "" {
				hybrid.Tokenizer = nemotronHybridTokenizer
			}
			if hybrid.MaxTokens == 0 {
				hybrid.MaxTokens = DefaultHybridMaxTokens
			}
			if hybrid.IncludeRawText == nil {
				hybrid.IncludeRawText = boolPtr(true)
			}
			if hybrid.UseMarkdownTables == nil {
				hybrid.UseMarkdownTables = boolPtr(true)
			}
		}
	case StageTypeVectorEmbeddingsGenerator:
		if stage.VectorEmbeddingsGeneratorConfig == nil {
			stage.VectorEmbeddingsGeneratorConfig = &VectorEmbeddingsGeneratorConfig{}
		}
		if stage.VectorEmbeddingsGeneratorConfig.ModelName == "" {
			stage.VectorEmbeddingsGeneratorConfig.ModelName = DefaultEmbeddingModelName
		}
	default:
	}
}

// validateNemotronHybridV1 enforces the stage coupling this profile depends
// on: vlm output is chunked by the hybrid chunker, and chunks are sized for
// the one embedding model the tokenizer was chosen for.
func validateNemotronHybridV1(stages []PipelineStage) error {
	usesVLM := false
	for _, stage := range stages {
		if stage.DocumentProcessorConfig != nil && stage.DocumentProcessorConfig.DoclingConfig.Pipeline == PipelineVLM {
			usesVLM = true
		}
	}

	var errs []error
	for _, stage := range stages {
		switch stage.Type {
		case StageTypeChunksGenerator:
			chunking := stage.ChunksGeneratorConfig
			if chunking == nil || chunking.Strategy != ChunkingStrategyDoclingHybrid {
				if usesVLM {
					errs = append(errs, fmt.Errorf("stage %q: the vlm pipeline needs the %s strategy",
						stage.Name, ChunkingStrategyDoclingHybrid))
				}
			} else if chunking.HybridChunkerConfig.MaxTokens > DefaultHybridMaxTokens {
				errs = append(errs, fmt.Errorf("stage %q: maxTokens %d is over the %d the embedding model accepts",
					stage.Name, chunking.HybridChunkerConfig.MaxTokens, DefaultHybridMaxTokens))
			}
		case StageTypeVectorEmbeddingsGenerator:
			if stage.VectorEmbeddingsGeneratorConfig == nil ||
				stage.VectorEmbeddingsGeneratorConfig.ModelName != DefaultEmbeddingModelName {
				errs = append(errs, fmt.Errorf("stage %q: %s supports only the %s embedding model",
					stage.Name, ProfileNemotronHybridV1, DefaultEmbeddingModelName))
			}
		default:
		}
	}
	return errors.Join(errs...)
}
