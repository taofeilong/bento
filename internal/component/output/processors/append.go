package processors

import (
	"github.com/warpstreamlabs/bento/internal/bundle"
	"github.com/warpstreamlabs/bento/internal/component/output"
	"github.com/warpstreamlabs/bento/internal/component/processor"
	"github.com/warpstreamlabs/bento/internal/pipeline/constructor"
)

// AppendFromConfig takes a variant arg of pipeline constructor functions and
// returns a new slice of them where the processors of the provided output
// configuration will also be initialized.
func AppendFromConfig(conf output.Config, mgr bundle.NewManagement, pipelines ...processor.PipelineConstructorFunc) []processor.PipelineConstructorFunc {
	if len(conf.Processors) > 0 {
		pipelines = append(pipelines, []processor.PipelineConstructorFunc{func() (processor.Pipeline, error) {
			// fork：统一构造，支持处理器的 error_output。
			return constructor.NewChain(mgr, conf.Processors)
		}}...)
	}
	return pipelines
}

// WrapConstructor provides a way to define an output constructor without
// manually initializing processors of the config.
func WrapConstructor(fn func(output.Config, bundle.NewManagement) (output.Streamed, error)) bundle.OutputConstructor {
	return func(c output.Config, nm bundle.NewManagement, pcf ...processor.PipelineConstructorFunc) (output.Streamed, error) {
		o, err := fn(c, nm)
		if err != nil {
			return nil, err
		}
		pcf = AppendFromConfig(c, nm, pcf...)
		return output.WrapWithPipelines(o, pcf...)
	}
}
