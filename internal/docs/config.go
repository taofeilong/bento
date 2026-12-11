package docs

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/Jeffail/gabs/v2"
)

// fork：label 不再限制成小写 ASCII 标识符，允许任意语言的文字（wuc 直接用画布节点名做 label，
// 日志、报错、指标里看到的就是画布上的名字）。原版的限制是为了让 label 在任何监控后端里都能
// 当指标标签、在 YAML 里不加引号也能写；本 fork 的 YAML 由程序生成、指标由自己的导出插件
// 处理，用不上这条约束。仍然禁止控制字符（换行会打乱日志和 YAML）和下划线开头（保留给内部用）。
// 运行时不校验 label，它只是展示名和查表的键，唯一性检查不变。
const labelExpression = `^[^\p{Cc}]+$`

var (
	labelRe = regexp.MustCompile(labelExpression)

	// ErrBadLabel is returned when creating a component with a bad label.
	ErrBadLabel = fmt.Errorf("must not be blank, contain control characters or start with an underscore")
)

// ValidateLabel attempts to validate the contents of a component label.
func ValidateLabel(label string) error {
	if strings.HasPrefix(label, "_") || strings.TrimSpace(label) == "" {
		return ErrBadLabel
	}
	if !labelRe.MatchString(label) {
		return ErrBadLabel
	}
	return nil
}

var labelField = FieldString(
	"label", "An optional label to use as an identifier for observability data such as metrics and logging.",
).OmitWhen(func(field, parent any) (string, bool) {
	gObj := gabs.Wrap(parent)
	if typeStr, exists := gObj.S("type").Data().(string); exists && typeStr == "resource" {
		return "label field should be omitted when pointing to a resource", true
	}
	if resourceStr, exists := gObj.S("resource").Data().(string); exists && resourceStr != "" {
		return "label field should be omitted when pointing to a resource", true
	}
	return "", false
}).AtVersion("1.0.0").LinterFunc(func(ctx LintContext, line, col int, v any) []Lint {
	l, _ := v.(string)
	if l == "" {
		return nil
	}
	if err := ValidateLabel(l); err != nil {
		return []Lint{
			NewLintError(line, LintBadLabel, fmt.Errorf("invalid label '%v': %w", l, err)),
		}
	}
	prevLine, exists := ctx.labelsToLine[l]
	if exists {
		return []Lint{
			NewLintError(line, LintDuplicateLabel, fmt.Errorf("label '%v' collides with a previously defined label at line %v", l, prevLine)),
		}
	}
	ctx.labelsToLine[l] = line
	return nil
}).HasDefault("")

// ReservedFieldsByType returns a map of fields for a specific type.
func ReservedFieldsByType(t Type) map[string]FieldSpec {
	m := map[string]FieldSpec{
		"type":   FieldString("type", ""),
		"plugin": FieldObject("plugin", ""),
	}
	if t == TypeInput || t == TypeOutput {
		m["processors"] = FieldProcessor("processors", "").Array().OmitWhen(func(field, _ any) (string, bool) {
			if arr, ok := field.([]any); ok && len(arr) == 0 {
				return "field processors is empty and can be removed", true
			}
			return "", false
		})
	}
	if t == TypeMetrics {
		m["mapping"] = MetricsMappingFieldSpec("mapping")
	}
	if t == TypeProcessor {
		// fork 新增：处理器的错误输出，出错的批交给它。
		m["error_output"] = FieldOutput(
			"error_output", "An output that receives batches this processor marked as failed.",
		).Optional()
	}
	if _, isLabelType := map[Type]struct{}{
		TypeInput:     {},
		TypeProcessor: {},
		TypeOutput:    {},
		TypeCache:     {},
		TypeRateLimit: {},
	}[t]; isLabelType {
		m["label"] = labelField
	}
	return m
}

func getInferenceCandidateFromList(docProvider Provider, t Type, l []string) (string, ComponentSpec, error) {
	ignore := ReservedFieldsByType(t)

	var candidates []string
	var inferred string
	var inferredSpec ComponentSpec
	for _, k := range l {
		if _, exists := ignore[k]; exists {
			continue
		}
		candidates = append(candidates, k)
		if spec, exists := docProvider.GetDocs(k, t); exists {
			if inferred != "" {
				candidates = []string{inferred, k}
				sort.Strings(candidates)
				return "", ComponentSpec{}, fmt.Errorf(
					"unable to infer %v type, multiple candidates '%v' and '%v'", string(t), candidates[0], candidates[1],
				)
			}
			inferred = k
			inferredSpec = spec
		}
	}

	if len(candidates) == 0 {
		return "", ComponentSpec{}, fmt.Errorf("an explicit %v type must be specified", string(t))
	}

	if inferred == "" {
		sort.Strings(candidates)
		return "", ComponentSpec{}, fmt.Errorf("unable to infer %v type from candidates: %v", string(t), candidates)
	}
	return inferred, inferredSpec, nil
}

// SanitiseConfig contains fields describing the desired behaviour of the config
// sanitiser such as removing certain fields.
type SanitiseConfig struct {
	RemoveTypeField  bool
	RemoveDeprecated bool
	ScrubSecrets     bool
	ForExample       bool
	Filter           FieldFilter
	DocsProvider     Provider
}

// NewSanitiseConfig creates a new sanitise config.
func NewSanitiseConfig(prov Provider) SanitiseConfig {
	return SanitiseConfig{
		DocsProvider: prov,
	}
}
