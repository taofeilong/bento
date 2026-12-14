package service

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStreamBuilderDisableEnvVarInterpolation(t *testing.T) {
	const conf = `generate:
  mapping: 'root = "${WUC_TEST_ENV} ${WUC_TEST_ENV:def} ${{WUC_TEST_ENV}}"'
`
	lookup := func(name string) (string, bool) {
		if name == "WUC_TEST_ENV" {
			return "SECRET", true
		}
		return "", false
	}

	on := NewStreamBuilder()
	on.SetEnvVarLookupFunc(lookup)
	node, err := on.getYAMLNode([]byte(conf))
	require.NoError(t, err)
	assert.Equal(t, `root = "SECRET SECRET ${WUC_TEST_ENV}"`, node.Content[1].Content[1].Value)

	off := NewStreamBuilder()
	off.SetEnvVarLookupFunc(lookup)
	off.DisableEnvVarInterpolation()
	node, err = off.getYAMLNode([]byte(conf))
	require.NoError(t, err)
	assert.Equal(t, `root = "${WUC_TEST_ENV} ${WUC_TEST_ENV:def} ${{WUC_TEST_ENV}}"`, node.Content[1].Content[1].Value)

	require.NoError(t, off.AddInputYAML(conf))
}
