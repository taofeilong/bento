package docs

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fork：LinterBlobl 声明时不解析 bloblang，第一次 lint 时才解析。
func TestLinterBloblParsesLazily(t *testing.T) {
	const rule = `root = if this < 0 { "Cannot set a negative value" }`

	// 声明本身很轻：解析一次 bloblang 要上千次分配。
	allocs := testing.AllocsPerRun(100, func() { _ = FieldInt("a", "").LinterBlobl(rule) })
	assert.Less(t, allocs, 20.0, "声明 lint 规则时不应解析 bloblang")

	f := FieldInt("a", "").LinterBlobl(rule)
	assert.Equal(t, rule, f.Linter)
	require.NotNil(t, f.customLintFn)

	// 并发首次 lint：只解析一次，结果正确（配合 -race）。
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if i%2 == 0 {
				lints := f.customLintFn(LintContext{}, 3, 1, -1)
				if assert.Len(t, lints, 1) {
					assert.Equal(t, "Cannot set a negative value", lints[0].What)
					assert.Equal(t, 3, lints[0].Line)
				}
			} else {
				assert.Empty(t, f.customLintFn(LintContext{}, 3, 1, 1))
			}
		}(i)
	}
	wg.Wait()
}

func TestLinterBloblParseErrorReportedOnLint(t *testing.T) {
	f := FieldString("a", "").LinterBlobl(`root = this.(`)
	require.NotNil(t, f.customLintFn)
	for i := 0; i < 2; i++ {
		lints := f.customLintFn(LintContext{}, 7, 1, "x")
		if assert.Len(t, lints, 1) {
			assert.Equal(t, LintCustom, lints[0].Type)
			assert.Equal(t, 7, lints[0].Line)
			assert.Contains(t, lints[0].What, "field lint mapping itself failed to parse")
		}
	}
}

func TestLinterBloblEmptyClears(t *testing.T) {
	f := FieldInt("a", "").LinterBlobl(`root = "x"`).LinterBlobl("")
	assert.Empty(t, f.Linter)
	assert.Nil(t, f.customLintFn)
}
