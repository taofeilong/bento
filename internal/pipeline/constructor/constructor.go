package constructor

import (
	"errors"
	"fmt"
	"strconv"

	"github.com/warpstreamlabs/bento/internal/bundle"
	"github.com/warpstreamlabs/bento/internal/component/output"
	"github.com/warpstreamlabs/bento/internal/component/processor"
	"github.com/warpstreamlabs/bento/internal/pipeline"
)

// New creates a pipeline from a config.
func New(conf pipeline.Config, mgr bundle.NewManagement) (processor.Pipeline, error) {
	steps, err := NewSteps(mgr, conf.Processors)
	if err != nil {
		return nil, err
	}
	if conf.Threads == 1 {
		return pipeline.NewRoutedProcessor(steps, mgr.GetGeneric)
	}
	processors := make([]processor.V1, len(steps))
	for i, s := range steps {
		if s.ErrorOutput != nil {
			return nil, errors.New("error_output requires pipeline.threads to be 1")
		}
		processors[i] = s.Proc
	}
	return pipeline.NewPool(conf.Threads, mgr.Logger(), processors...)
}

// NewChain 构造输入/输出 processors 使用的处理器链（fork 新增，支持 error_output）。
func NewChain(mgr bundle.NewManagement, confs []processor.Config) (processor.Pipeline, error) {
	steps, err := NewSteps(mgr, confs)
	if err != nil {
		return nil, err
	}
	return pipeline.NewRoutedProcessor(steps, mgr.GetGeneric)
}

// NewSteps 依次构造处理器，以及顶层处理器上配置的 error_output。
func NewSteps(mgr bundle.NewManagement, confs []processor.Config) ([]pipeline.Step, error) {
	steps := make([]pipeline.Step, len(confs))
	for j, procConf := range confs {
		pMgr := mgr.IntoPath("processors", strconv.Itoa(j))

		errConf := procConf.ErrorOutput
		procConf.ErrorOutput = nil

		proc, err := pMgr.NewProcessor(procConf)
		if err != nil {
			return nil, err
		}
		steps[j] = pipeline.Step{Proc: proc, Label: procConf.Label}
		if errConf == nil {
			continue
		}

		oConf, err := output.FromAny(mgr.Environment(), errConf)
		if err != nil {
			return nil, fmt.Errorf("failed to parse error_output of processor '%v': %w", procConf.Type, err)
		}
		if steps[j].ErrorOutput, err = pMgr.IntoPath("error_output").NewOutput(oConf); err != nil {
			return nil, fmt.Errorf("failed to create error_output of processor '%v': %w", procConf.Type, err)
		}
	}
	return steps, nil
}
