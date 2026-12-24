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

package controller

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	operatorv1alpha1 "github.com/redhat-data-and-ai/unstructured-data-controller/api/v1alpha1"
)

func TestProfiledStages(t *testing.T) {
	stages := []operatorv1alpha1.PipelineStage{
		{Name: "convert", Type: operatorv1alpha1.StageTypeDocumentProcessor},
		{Name: "chunk", Type: operatorv1alpha1.StageTypeChunksGenerator, ChunksGeneratorConfig: &operatorv1alpha1.ChunksGeneratorConfig{}},
	}

	t.Run("legacy renders the stages unchanged", func(t *testing.T) {
		got, err := profiledStages(operatorv1alpha1.ProfileLegacy, stages)
		require.NoError(t, err)
		assert.Equal(t, stages, got)
	})

	t.Run("a profile is applied to copies, not to the pipeline's stages", func(t *testing.T) {
		got, err := profiledStages(operatorv1alpha1.ProfileNemotronHybridV1, stages)
		require.NoError(t, err)
		assert.Equal(t, operatorv1alpha1.PipelineVLM, got[0].DocumentProcessorConfig.DoclingConfig.Pipeline)
		assert.Equal(t, operatorv1alpha1.ChunkingStrategyDoclingHybrid, got[1].ChunksGeneratorConfig.Strategy)
		assert.Nil(t, stages[0].DocumentProcessorConfig)
		assert.Empty(t, stages[1].ChunksGeneratorConfig.Strategy)
	})

	t.Run("an unknown profile is an error", func(t *testing.T) {
		_, err := profiledStages("nemotron-hybrid-v0", stages)
		require.EqualError(t, err, `unknown profile "nemotron-hybrid-v0"`)
	})

	t.Run("stages that break the profile's rules are an error", func(t *testing.T) {
		incompatible := []operatorv1alpha1.PipelineStage{
			{Name: "convert", Type: operatorv1alpha1.StageTypeDocumentProcessor, DocumentProcessorConfig: &operatorv1alpha1.DocumentProcessorConfig{
				DoclingConfig: operatorv1alpha1.DoclingConfig{Pipeline: operatorv1alpha1.PipelineVLM},
			}},
			{Name: "chunk", Type: operatorv1alpha1.StageTypeChunksGenerator, ChunksGeneratorConfig: &operatorv1alpha1.ChunksGeneratorConfig{
				Strategy: operatorv1alpha1.ChunkingStrategyRecursiveCharacter,
			}},
		}
		_, err := profiledStages(operatorv1alpha1.ProfileNemotronHybridV1, incompatible)
		require.EqualError(t, err,
			`profile nemotron-hybrid-v1: stage "chunk": the vlm pipeline needs the doclingHybridChunker strategy`)
	})
}
