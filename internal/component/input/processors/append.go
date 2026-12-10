package processors

import (
	"fmt"

	"github.com/warpstreamlabs/bento/internal/bundle"
	"github.com/warpstreamlabs/bento/internal/component/input"
	"github.com/warpstreamlabs/bento/internal/component/processor"
	"github.com/warpstreamlabs/bento/internal/pipeline/constructor"
)

// AppendFromConfig takes a variant arg of pipeline constructor functions and
// returns a new slice of them where the processors of the provided input
// configuration will also be initialized.
func AppendFromConfig(conf input.Config, mgr bundle.NewManagement, pipelines ...processor.PipelineConstructorFunc) []processor.PipelineConstructorFunc {
	if len(conf.Processors) > 0 {
		pipelines = append([]processor.PipelineConstructorFunc{func() (processor.Pipeline, error) {
			// fork：统一构造，支持处理器的 error_output。
			p, err := constructor.NewChain(mgr, conf.Processors)
			if err != nil {
				return nil, fmt.Errorf("failed to create input processors: %v", err)
			}
			return p, nil
		}}, pipelines...)
	}
	return pipelines
}

// WrapConstructor provides a way to define an input constructor without
// manually initializing processors of the config.
func WrapConstructor(fn func(input.Config, bundle.NewManagement) (input.Streamed, error)) bundle.InputConstructor {
	return func(c input.Config, nm bundle.NewManagement) (input.Streamed, error) {
		i, err := fn(c, nm)
		if err != nil {
			return nil, err
		}
		pcf := AppendFromConfig(c, nm)
		return input.WrapWithPipelines(i, pcf...)
	}
}
