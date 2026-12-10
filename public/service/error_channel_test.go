package service_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/warpstreamlabs/bento/public/components/pure"
	"github.com/warpstreamlabs/bento/public/service"
)

// fork 新增：处理器 error_output 与未路由错误回调的测试。

type ecCollector struct {
	mu        sync.Mutex
	contents  []string
	metas     []map[string]string
	failTimes int32
	calls     atomic.Int32
}

func (c *ecCollector) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.contents...)
}

var (
	ecMu         sync.Mutex
	ecCollectors = map[string]*ecCollector{}
	ecHandler    atomic.Pointer[func(error)]
)

func ecGet(name string) *ecCollector {
	ecMu.Lock()
	defer ecMu.Unlock()
	c, ok := ecCollectors[name]
	if !ok {
		c = &ecCollector{}
		ecCollectors[name] = c
	}
	return c
}

type ecFailOn struct {
	word string
	copy bool // 出错时换成 Copy() 后的消息再 SetError（Copy 不带 onErr 回调）
}

func (p *ecFailOn) ProcessBatch(_ context.Context, b service.MessageBatch) ([]service.MessageBatch, error) {
	out := make(service.MessageBatch, len(b))
	for i, m := range b {
		out[i] = m
		raw, _ := m.AsBytes()
		if strings.Contains(string(raw), p.word) {
			if p.copy {
				m = m.Copy()
				out[i] = m
			}
			m.SetError(errors.New("contains " + p.word))
		}
	}
	return []service.MessageBatch{out}, nil
}
func (p *ecFailOn) Close(context.Context) error { return nil }

type ecOut struct{ c *ecCollector }

func (o *ecOut) Connect(context.Context) error { return nil }
func (o *ecOut) WriteBatch(_ context.Context, b service.MessageBatch) error {
	if o.c.calls.Add(1) <= o.c.failTimes {
		return errors.New("simulated write failure")
	}
	o.c.mu.Lock()
	defer o.c.mu.Unlock()
	for _, m := range b {
		raw, _ := m.AsBytes()
		o.c.contents = append(o.c.contents, string(raw))
		meta := map[string]string{}
		_ = m.MetaWalk(func(k, v string) error { meta[k] = v; return nil })
		if m.GetError() != nil {
			meta["__errored"] = "true"
		}
		o.c.metas = append(o.c.metas, meta)
	}
	return nil
}
func (o *ecOut) Close(context.Context) error { return nil }

func ecEnv(t *testing.T) *service.Environment {
	t.Helper()
	env := service.NewEnvironment()
	require.NoError(t, env.RegisterBatchProcessor("zz_fail_on",
		service.NewConfigSpec().Field(service.NewStringField("word").Default("bad")).
			Field(service.NewBoolField("set_handler").Default(false)).
			Field(service.NewBoolField("copy").Default(false)),
		func(conf *service.ParsedConfig, res *service.Resources) (service.BatchProcessor, error) {
			word, _ := conf.FieldString("word")
			cp, _ := conf.FieldBool("copy")
			if set, _ := conf.FieldBool("set_handler"); set {
				service.SetUnroutedErrorHandler(res, func(err error) {
					if h := ecHandler.Load(); h != nil {
						(*h)(err)
					}
				})
			}
			return &ecFailOn{word: word, copy: cp}, nil
		}))
	require.NoError(t, env.RegisterBatchOutput("zz_collect",
		service.NewConfigSpec().Field(service.NewStringField("name")).
			Field(service.NewIntField("fail_times").Default(0)),
		func(conf *service.ParsedConfig, _ *service.Resources) (service.BatchOutput, service.BatchPolicy, int, error) {
			name, _ := conf.FieldString("name")
			ft, _ := conf.FieldInt("fail_times")
			c := ecGet(name)
			c.failTimes = int32(ft)
			return &ecOut{c: c}, service.BatchPolicy{}, 1, nil
		}))
	return env
}

type ecStream struct {
	stream  *service.Stream
	produce service.MessageBatchHandlerFunc
	done    chan error
}

func ecStart(t *testing.T, env *service.Environment, procs []string, mainName string) *ecStream {
	t.Helper()
	b := env.NewStreamBuilder()
	require.NoError(t, b.SetLoggerYAML("level: none"))
	b.SetThreads(1)
	produce, err := b.AddBatchProducerFunc()
	require.NoError(t, err)
	for _, p := range procs {
		require.NoError(t, b.AddProcessorYAML(p))
	}
	require.NoError(t, b.AddOutputYAML("zz_collect: { name: "+mainName+" }"))
	s, err := b.Build()
	require.NoError(t, err)
	es := &ecStream{stream: s, produce: produce, done: make(chan error, 1)}
	go func() { es.done <- s.Run(context.Background()) }()
	t.Cleanup(func() { _ = s.StopWithin(5 * time.Second) })
	return es
}

func ecBatch(contents ...string) service.MessageBatch {
	b := make(service.MessageBatch, len(contents))
	for i, c := range contents {
		b[i] = service.NewMessage([]byte(c))
	}
	return b
}

func ecName(t *testing.T, suffix string) string {
	return strings.ReplaceAll(t.Name(), "/", "_") + "_" + suffix
}

func TestErrorOutput_RoutesErroredMessages(t *testing.T) {
	env := ecEnv(t)
	main, errOut := ecName(t, "main"), ecName(t, "err")
	s := ecStart(t, env, []string{
		"label: p1\nzz_fail_on: { word: bad }\nerror_output:\n  zz_collect: { name: " + errOut + " }",
		`mapping: 'root = content().uppercase()'`,
	}, main)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.produce(ctx, ecBatch("ok1", "bad1", "ok2", "bad2")))

	assert.Equal(t, []string{"OK1", "OK2"}, ecGet(main).snapshot())
	e := ecGet(errOut)
	assert.Equal(t, []string{"bad1", "bad2"}, e.snapshot(), "错误行原样，后续处理器看不到")
	for _, m := range e.metas {
		assert.Equal(t, "p1", m[service.MetaProcessorErrorLabel])
		assert.Contains(t, m[service.MetaProcessorError], "contains bad")
		assert.Empty(t, m["__errored"], "交给错误输出前清除错误标记")
	}
}

func TestErrorOutput_CopiedMessageIsSplit(t *testing.T) {
	env := ecEnv(t)
	main, errOut := ecName(t, "main"), ecName(t, "err")
	s := ecStart(t, env, []string{
		"label: p1\nzz_fail_on: { word: bad, copy: true }\nerror_output:\n  zz_collect: { name: " + errOut + " }",
	}, main)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.produce(ctx, ecBatch("ok1", "bad1", "ok2")))
	assert.Equal(t, []string{"ok1", "ok2"}, ecGet(main).snapshot())
	assert.Equal(t, []string{"bad1"}, ecGet(errOut).snapshot())
}

func TestErrorOutput_NativeMappingIsSplit(t *testing.T) {
	env := ecEnv(t)
	main, errOut := ecName(t, "main"), ecName(t, "err")
	s := ecStart(t, env, []string{
		"label: m1\nmapping: 'root = if content() == \"bad\" { throw(\"boom\") } else { content() }'\nerror_output:\n  zz_collect: { name: " + errOut + " }",
	}, main)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.produce(ctx, ecBatch("a", "bad", "b")))
	assert.Equal(t, []string{"a", "b"}, ecGet(main).snapshot())
	assert.Equal(t, []string{"bad"}, ecGet(errOut).snapshot())
}

func TestErrorOutput_Parallel(t *testing.T) {
	env := ecEnv(t)
	main, errOut := ecName(t, "main"), ecName(t, "err")
	s := ecStart(t, env, []string{
		"label: par\nparallel:\n  cap: 4\n  processors:\n    - zz_fail_on: { word: bad }\nerror_output:\n  zz_collect: { name: " + errOut + " }",
	}, main)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.produce(ctx, ecBatch("a", "bad1", "b", "bad2", "c")))
	assert.Equal(t, []string{"a", "b", "c"}, ecGet(main).snapshot())
	assert.Equal(t, []string{"bad1", "bad2"}, ecGet(errOut).snapshot())
}

func TestErrorOutput_ErrorOutputRetriesBeforeAck(t *testing.T) {
	env := ecEnv(t)
	main, errOut := ecName(t, "main"), ecName(t, "err")
	s := ecStart(t, env, []string{
		"label: p1\nzz_fail_on: {}\nerror_output:\n  retry:\n    backoff: { initial_interval: 10ms, max_interval: 10ms }\n    output:\n      zz_collect: { name: " + errOut + ", fail_times: 3 }",
	}, main)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.produce(ctx, ecBatch("ok", "bad")))
	assert.Equal(t, []string{"ok"}, ecGet(main).snapshot())
	assert.Equal(t, []string{"bad"}, ecGet(errOut).snapshot(), "写失败 3 次后成功，只写一次")
	assert.Equal(t, int32(4), ecGet(errOut).calls.Load())
}

// 错误输出一直写不进去（retry 无限重试）时，流仍能在 StopWithin 时限内强制停止。
func TestErrorOutput_StuckErrorOutputDoesNotBlockStop(t *testing.T) {
	env := ecEnv(t)
	main, errOut := ecName(t, "main"), ecName(t, "err")
	s := ecStart(t, env, []string{
		"label: p1\nzz_fail_on: {}\nerror_output:\n  retry:\n    backoff: { initial_interval: 10ms, max_interval: 10ms }\n    output:\n      zz_collect: { name: " + errOut + ", fail_times: 1000000000 }",
	}, main)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() { _ = s.produce(ctx, ecBatch("bad")) }()
	time.Sleep(300 * time.Millisecond)

	start := time.Now()
	_ = s.stream.StopWithin(2 * time.Second)
	select {
	case <-s.done:
	case <-time.After(3 * time.Second):
		t.Fatal("错误输出卡住时流没有停下来")
	}
	if took := time.Since(start); took > 3*time.Second {
		t.Fatalf("停止耗时 %v", took)
	}
}

func TestErrorOutput_UnroutedHoldsBatchAndCallsHandler(t *testing.T) {
	env := ecEnv(t)
	main, errOut := ecName(t, "main"), ecName(t, "err")
	called := make(chan error, 4)
	h := func(err error) { called <- err }
	ecHandler.Store(&h)
	defer ecHandler.Store(nil)

	s := ecStart(t, env, []string{
		"label: p1\nzz_fail_on: { word: x1, set_handler: true }\nerror_output:\n  zz_collect: { name: " + errOut + " }",
		"label: p2\nzz_fail_on: { word: bad }", // 没配 error_output
	}, main)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.produce(ctx, ecBatch("ok0")), "第一批正常")

	produced := make(chan error, 1)
	go func() { produced <- s.produce(ctx, ecBatch("ok1", "x1", "bad", "ok2")) }()

	select {
	case err := <-called:
		assert.Contains(t, err.Error(), "contains bad")
	case <-time.After(3 * time.Second):
		t.Fatal("未路由错误没有调用回调")
	}
	select {
	case err := <-produced:
		t.Fatalf("坏批不应被确认，实际返回 %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	assert.Equal(t, []string{"ok0"}, ecGet(main).snapshot(), "坏批整批不写")
	assert.Empty(t, ecGet(errOut).snapshot(), "同批的错误行也不发出")

	start := time.Now()
	require.NoError(t, s.stream.StopWithin(5*time.Second))
	took := time.Since(start)
	t.Logf("停止耗时 %v", took)
	assert.Less(t, took, time.Second, "流开始停止后应立即释放持有的批，不等优雅停止超时")
	select {
	case err := <-produced:
		assert.Error(t, err, "释放时 nack，不能确认")
	case <-time.After(time.Second):
		t.Fatal("停止后持有的批应被 nack 释放")
	}
	assert.Equal(t, []string{"ok0"}, ecGet(main).snapshot())
	assert.Len(t, called, 0, "回调只调用一次")
}

// 带 auto_replay_nacks 的输入（kafka_franz、CDC、表输入都是）：未路由错误的批及之后的批，
// 源头的 ack 都不会被调用（位点不提交）；之前的批正常确认；停止不等超时。
type ecSeqInput struct {
	mu    sync.Mutex
	next  int
	items []string
	acked []string
}

func (i *ecSeqInput) Connect(context.Context) error { return nil }
func (i *ecSeqInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	i.mu.Lock()
	if i.next >= len(i.items) {
		i.mu.Unlock()
		<-ctx.Done()
		return nil, nil, ctx.Err()
	}
	v := i.items[i.next]
	i.next++
	i.mu.Unlock()
	return ecBatch(v), func(_ context.Context, err error) error {
		if err == nil {
			i.mu.Lock()
			i.acked = append(i.acked, v)
			i.mu.Unlock()
		}
		return nil
	}, nil
}
func (i *ecSeqInput) Close(context.Context) error { return nil }

func TestErrorOutput_UnroutedWithAutoReplayInput(t *testing.T) {
	env := ecEnv(t)
	main := ecName(t, "main")
	in := &ecSeqInput{items: []string{"ok1", "ok2", "bad", "ok3", "ok4"}}
	require.NoError(t, env.RegisterBatchInput("zz_seq",
		service.NewConfigSpec().Field(service.NewAutoRetryNacksToggleField()),
		func(conf *service.ParsedConfig, _ *service.Resources) (service.BatchInput, error) {
			return service.AutoRetryNacksBatchedToggled(conf, in)
		}))
	called := make(chan error, 4)
	h := func(err error) { called <- err }
	ecHandler.Store(&h)
	defer ecHandler.Store(nil)

	b := env.NewStreamBuilder()
	require.NoError(t, b.SetLoggerYAML("level: none"))
	b.SetThreads(1)
	require.NoError(t, b.AddInputYAML("zz_seq: {}"))
	require.NoError(t, b.AddProcessorYAML("zz_fail_on: { word: bad, set_handler: true }"))
	require.NoError(t, b.AddOutputYAML("zz_collect: { name: "+main+" }"))
	strm, err := b.Build()
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- strm.Run(context.Background()) }()

	select {
	case <-called:
	case <-time.After(5 * time.Second):
		t.Fatal("没有调用未路由错误回调")
	}
	start := time.Now()
	require.NoError(t, strm.StopWithin(5*time.Second))
	took := time.Since(start)
	t.Logf("停止耗时 %v", took)
	assert.Less(t, took, time.Second)
	<-done

	assert.Equal(t, []string{"ok1", "ok2"}, ecGet(main).snapshot(), "坏批之后的不写")
	in.mu.Lock()
	defer in.mu.Unlock()
	assert.ElementsMatch(t, []string{"ok1", "ok2"}, in.acked, "坏批及之后的源头都不确认（确认在各自的协程里，顺序不定）")
}

func TestErrorOutput_UnroutedWithoutHandlerKeepsBentoBehaviour(t *testing.T) {
	env := ecEnv(t)
	main := ecName(t, "main")
	s := ecStart(t, env, []string{"zz_fail_on: {}"}, main)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, s.produce(ctx, ecBatch("ok", "bad")))
	c := ecGet(main)
	assert.Equal(t, []string{"ok", "bad"}, c.snapshot())
	assert.Equal(t, "true", c.metas[1]["__errored"])
}

func TestErrorOutput_OutputProcessors(t *testing.T) {
	env := ecEnv(t)
	main, errOut := ecName(t, "main"), ecName(t, "err")
	b := env.NewStreamBuilder()
	require.NoError(t, b.SetLoggerYAML("level: none"))
	b.SetThreads(1)
	produce, err := b.AddBatchProducerFunc()
	require.NoError(t, err)
	require.NoError(t, b.AddOutputYAML(`
processors:
  - label: op1
    zz_fail_on: {}
    error_output:
      zz_collect: { name: `+errOut+` }
zz_collect: { name: `+main+` }
`))
	s, err := b.Build()
	require.NoError(t, err)
	go func() { _ = s.Run(context.Background()) }()
	defer func() { _ = s.StopWithin(5 * time.Second) }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, produce(ctx, ecBatch("ok", "bad")))
	assert.Equal(t, []string{"ok"}, ecGet(main).snapshot())
	assert.Equal(t, []string{"bad"}, ecGet(errOut).snapshot())
}

func TestErrorOutput_ConfigRules(t *testing.T) {
	env := ecEnv(t)

	t.Run("nested is rejected", func(t *testing.T) {
		b := env.NewStreamBuilder()
		require.NoError(t, b.SetLoggerYAML("level: none"))
		b.SetThreads(1)
		_, err := b.AddBatchProducerFunc()
		require.NoError(t, err)
		require.NoError(t, b.AddProcessorYAML("try:\n  - zz_fail_on: {}\n    error_output:\n      drop: {}"))
		require.NoError(t, b.AddOutputYAML("drop: {}"))
		err = ecBuildAndRun(b)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "error_output is only supported on top level")
	})

	t.Run("threads must be 1", func(t *testing.T) {
		b := env.NewStreamBuilder()
		require.NoError(t, b.SetLoggerYAML("level: none"))
		b.SetThreads(4)
		_, err := b.AddBatchProducerFunc()
		require.NoError(t, err)
		require.NoError(t, b.AddProcessorYAML("zz_fail_on: {}\nerror_output:\n  drop: {}"))
		require.NoError(t, b.AddOutputYAML("drop: {}"))
		err = ecBuildAndRun(b)
		require.Error(t, err)
		assert.Contains(t, err.Error(), "threads to be 1")
	})
}

// ecBuildAndRun 构造并运行流：组件在 Run 时才构造，配置错误从这里返回。
func ecBuildAndRun(b *service.StreamBuilder) error {
	s, err := b.Build()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	return s.Run(ctx)
}

func BenchmarkErrorOutput_NoErrors(b *testing.B) {
	for _, withRoute := range []bool{false, true} {
		name := "plain"
		proc := "zz_fail_on: { word: never }"
		if withRoute {
			name = "with_error_output"
			proc = "zz_fail_on: { word: never }\nerror_output:\n  drop: {}"
		}
		b.Run(name, func(b *testing.B) {
			env := service.NewEnvironment()
			require.NoError(b, env.RegisterBatchProcessor("zz_fail_on",
				service.NewConfigSpec().Field(service.NewStringField("word")),
				func(conf *service.ParsedConfig, _ *service.Resources) (service.BatchProcessor, error) {
					w, _ := conf.FieldString("word")
					return &ecFailOn{word: w}, nil
				}))
			sb := env.NewStreamBuilder()
			require.NoError(b, sb.SetLoggerYAML("level: none"))
			sb.SetThreads(1)
			produce, err := sb.AddBatchProducerFunc()
			require.NoError(b, err)
			for i := 0; i < 3; i++ {
				require.NoError(b, sb.AddProcessorYAML(proc))
			}
			require.NoError(b, sb.AddOutputYAML("drop: {}"))
			s, err := sb.Build()
			require.NoError(b, err)
			go func() { _ = s.Run(context.Background()) }()
			defer func() { _ = s.StopWithin(5 * time.Second) }()
			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := produce(ctx, ecBatch("hello")); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// 输出自己判定任务失败后一直断线（返回 ErrNotConnected，Bento 会无限重连重写）：流开始停止后
// 放弃重试、nack，优雅停止不等超时；源头不确认这一批及之后的。retry 包住时同样生效。
// 没有标记任务失败（用户正常停止）时仍按原样重试。
type ecDownOut struct {
	res   *service.Resources
	fatal bool
	mu    sync.Mutex
	wrote []string
}

func (o *ecDownOut) Connect(context.Context) error { return nil }
func (o *ecDownOut) WriteBatch(_ context.Context, b service.MessageBatch) error {
	raw, _ := b[0].AsBytes()
	if string(raw) == "bad" {
		if o.fatal {
			service.MarkStreamFatal(o.res)
		}
		return service.ErrNotConnected
	}
	o.mu.Lock()
	o.wrote = append(o.wrote, string(raw))
	o.mu.Unlock()
	return nil
}
func (o *ecDownOut) Close(context.Context) error { return nil }

func TestErrorOutput_FatalOutputAbortsOnStop(t *testing.T) {
	for _, tc := range []struct {
		name     string
		wrap     bool
		fatal    bool
		wantFast bool
	}{
		{"直接输出", false, true, true},
		{"retry 包住", true, true, true},
		{"用户正常停止（未标记失败）", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			env := service.NewEnvironment()
			in := &ecSeqInput{items: []string{"ok1", "ok2", "bad", "ok3"}}
			require.NoError(t, env.RegisterBatchInput("zz_seq",
				service.NewConfigSpec().Field(service.NewAutoRetryNacksToggleField()),
				func(conf *service.ParsedConfig, _ *service.Resources) (service.BatchInput, error) {
					return service.AutoRetryNacksBatchedToggled(conf, in)
				}))
			out := &ecDownOut{fatal: tc.fatal}
			require.NoError(t, env.RegisterBatchOutput("zz_down", service.NewConfigSpec(),
				func(_ *service.ParsedConfig, res *service.Resources) (service.BatchOutput, service.BatchPolicy, int, error) {
					out.res = res
					return out, service.BatchPolicy{}, 1, nil
				}))
			b := env.NewStreamBuilder()
			require.NoError(t, b.SetLoggerYAML("level: none"))
			require.NoError(t, b.AddInputYAML("zz_seq: {}"))
			outYAML := "zz_down: {}"
			if tc.wrap {
				outYAML = "retry:\n  output:\n    zz_down: {}"
			}
			require.NoError(t, b.AddOutputYAML(outYAML))
			strm, err := b.Build()
			require.NoError(t, err)
			done := make(chan error, 1)
			go func() { done <- strm.Run(context.Background()) }()

			deadline := time.Now().Add(5 * time.Second)
			for {
				out.mu.Lock()
				n := len(out.wrote)
				out.mu.Unlock()
				if n >= 2 || time.Now().After(deadline) {
					break
				}
				time.Sleep(10 * time.Millisecond)
			}
			time.Sleep(200 * time.Millisecond)

			start := time.Now()
			_ = strm.StopWithin(4 * time.Second)
			took := time.Since(start)
			<-done
			t.Logf("停止耗时 %v", took)
			if tc.wantFast {
				assert.Less(t, took, time.Second, "任务已失败：流停止时应放弃重试，不等超时")
			} else {
				assert.Greater(t, took, 2*time.Second, "正常停止：仍按原样重试到超时")
			}
			out.mu.Lock()
			wrote := append([]string(nil), out.wrote...)
			out.mu.Unlock()
			in.mu.Lock()
			acked := append([]string(nil), in.acked...)
			in.mu.Unlock()
			assert.NotContains(t, acked, "bad", "坏批的源头不确认")
			if tc.wrap {
				// Bento 原生 retry 输出在上一条的失败返回前就会转发下一条（不严格保序），ok3 可能已写入
				// 并确认；坏批没确认，Kafka 只提交连续确认的位点，坏批位点不会提交。
				assert.Subset(t, []string{"ok1", "ok2", "ok3"}, wrote)
			} else {
				assert.Equal(t, []string{"ok1", "ok2"}, wrote)
				assert.ElementsMatch(t, []string{"ok1", "ok2"}, acked, "坏批及之后的源头都不确认")
			}
		})
	}
}

type ecCountOut struct{ connects *atomic.Int32 }

func (o *ecCountOut) Connect(context.Context) error                          { o.connects.Add(1); return nil }
func (o *ecCountOut) WriteBatch(context.Context, service.MessageBatch) error { return nil }
func (o *ecCountOut) Close(context.Context) error                            { return nil }

type ecCloseIn struct{ closed *atomic.Int32 }

func (i *ecCloseIn) Connect(context.Context) error { return nil }
func (i *ecCloseIn) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	<-ctx.Done()
	return nil, nil, ctx.Err()
}
func (i *ecCloseIn) Close(context.Context) error { i.closed.Add(1); return nil }

// 流启动中途失败（主输出构造失败）：处理器的 error_output 没有启动（不连接），已经构造、
// 开始读取的输入被关闭，不留下运行中的组件。
func TestErrorOutput_StartFailureLeavesNothingRunning(t *testing.T) {
	env := ecEnv(t)
	var errOutConnects, inputClosed atomic.Int32
	require.NoError(t, env.RegisterBatchOutput("zz_count_out", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, service.BatchPolicy, int, error) {
			return &ecCountOut{connects: &errOutConnects}, service.BatchPolicy{}, 1, nil
		}))
	require.NoError(t, env.RegisterBatchOutput("zz_ctor_fail", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Resources) (service.BatchOutput, service.BatchPolicy, int, error) {
			return nil, service.BatchPolicy{}, 0, errors.New("ctor failed")
		}))
	require.NoError(t, env.RegisterBatchInput("zz_close_in", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Resources) (service.BatchInput, error) {
			return &ecCloseIn{closed: &inputClosed}, nil
		}))

	b := env.NewStreamBuilder()
	require.NoError(t, b.SetLoggerYAML("level: none"))
	b.SetThreads(1)
	require.NoError(t, b.AddInputYAML("zz_close_in: {}"))
	require.NoError(t, b.AddProcessorYAML("zz_fail_on: {}\nerror_output:\n  zz_count_out: {}"))
	require.NoError(t, b.AddOutputYAML("zz_ctor_fail: {}"))
	err := ecBuildAndRun(b)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "ctor failed")

	time.Sleep(300 * time.Millisecond)
	assert.Zero(t, errOutConnects.Load(), "流没启动成功，错误输出不应启动")
	assert.Equal(t, int32(1), inputClosed.Load(), "已经构造的输入应被关闭")
}
