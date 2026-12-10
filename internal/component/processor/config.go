package processor

import (
	"fmt"

	yaml "gopkg.in/yaml.v3"

	"github.com/warpstreamlabs/bento/internal/docs"
)

// Config is the all encompassing configuration struct for all processor types.
// Deprecated: Do not add new components here. Instead, use the public plugin
// APIs. Examples can be found in: ./internal/impl.
type Config struct {
	Label  string `json:"label" yaml:"label"`
	Type   string `json:"type" yaml:"type"`
	Plugin any    `json:"plugin,omitempty" yaml:"plugin,omitempty"`

	// ErrorOutput 是这个处理器的错误输出（fork 新增）：处理器执行后出错的批
	// 交给它，不再往下走。只允许出现在 pipeline、输入、输出 processors 的顶层项。
	// 类型为 *yaml.Node 或 map[string]any，由流水线构造时解析成输出配置。
	ErrorOutput any `json:"error_output,omitempty" yaml:"error_output,omitempty"`
}

// ErrorOutputField 是错误输出的保留字段名。
const ErrorOutputField = "error_output"

// NewConfig returns a configuration struct fully populated with default values.
// Deprecated: Do not add new components here. Instead, use the public plugin
// APIs. Examples can be found in: ./internal/impl.
func NewConfig() Config {
	return Config{
		Label:  "",
		Type:   "bounds_check",
		Plugin: nil,
	}
}

func FromAny(prov docs.Provider, value any) (conf Config, err error) {
	switch t := value.(type) {
	case Config:
		return t, nil
	case *yaml.Node:
		return fromYAML(prov, t)
	case map[string]any:
		return fromMap(prov, t)
	}
	err = fmt.Errorf("unexpected value, expected object, got %T", value)
	return
}

func fromMap(prov docs.Provider, value map[string]any) (conf Config, err error) {
	if conf.Type, _, err = docs.GetInferenceCandidateFromMap(prov, docs.TypeProcessor, value); err != nil {
		err = docs.NewLintError(0, docs.LintComponentNotFound, err)
		return
	}

	conf.Label, _ = value["label"].(string)
	if eo, exists := value[ErrorOutputField]; exists {
		conf.ErrorOutput = eo
	}

	if p, exists := value[conf.Type]; exists {
		conf.Plugin = p
	} else if p, exists := value["plugin"]; exists {
		conf.Plugin = p
	}
	return
}

func fromYAML(prov docs.Provider, value *yaml.Node) (conf Config, err error) {
	if conf.Type, _, err = docs.GetInferenceCandidateFromYAML(prov, docs.TypeProcessor, value); err != nil {
		err = docs.NewLintError(value.Line, docs.LintComponentNotFound, err)
		return
	}

	for i := 0; i < len(value.Content)-1; i += 2 {
		switch value.Content[i].Value {
		case "label":
			conf.Label = value.Content[i+1].Value
		case ErrorOutputField:
			conf.ErrorOutput = value.Content[i+1]
		}
	}

	pluginNode, err := docs.GetPluginConfigYAML(conf.Type, value)
	if err != nil {
		err = docs.NewLintError(value.Line, docs.LintFailedRead, err)
		return
	}

	conf.Plugin = &pluginNode
	return
}
