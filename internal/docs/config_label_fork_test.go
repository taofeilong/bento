package docs

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

// fork：label 允许任意语言文字，只禁止空白、控制字符和下划线开头。
func TestValidateLabelAllowsCanvasNames(t *testing.T) {
	for _, l := range []string{"foo", "foo_bar", "表输入", "写日志 (副本)", "a.b-c", "Kafka 输出#2"} {
		assert.NoError(t, ValidateLabel(l), "label: %q", l)
	}
	for _, l := range []string{"_foo", "", "   ", "a\nb", "a\tb", "a\x00b"} {
		assert.ErrorIs(t, ValidateLabel(l), ErrBadLabel, "label: %q", l)
	}
}
