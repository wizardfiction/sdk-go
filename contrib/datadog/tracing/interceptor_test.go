package tracing

import (
	"errors"
	"strings"
	"testing"

	"github.com/DataDog/dd-trace-go/v2/ddtrace/mocktracer"
	"github.com/DataDog/dd-trace-go/v2/ddtrace/tracer"
	"github.com/stretchr/testify/require"

	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/internal/interceptortest"
	"go.temporal.io/sdk/testsuite"
	"go.temporal.io/sdk/worker"
	"go.temporal.io/sdk/workflow"
)

type testTracer struct {
	interceptor.Tracer
	mt mocktracer.Tracer
}

func (t testTracer) SpanName(options *interceptor.TracerStartSpanOptions) string {
	return t.Tracer.(*tracerImpl).SpanName(options)
}

func (t testTracer) FinishedSpans() []*interceptortest.SpanInfo {
	return spanChildren(t.mt.FinishedSpans(), 0)
}

func spanChildren(spans []*mocktracer.Span, parentId uint64) (ret []*interceptortest.SpanInfo) {
	for _, s := range spans {
		if s.ParentID() == parentId {
			spanName := s.OperationName()
			ret = append(ret, interceptortest.Span(spanName, spanChildren(spans, s.SpanID())...))
		}
	}
	return
}

func TestSpanPropagation(t *testing.T) {
	// Start the mock tracer.
	mt := mocktracer.Start()
	defer mt.Stop()
	impl := NewTracer(TracerOptions{})
	testTracer := testTracer{
		Tracer: impl,
		mt:     mt,
	}
	interceptortest.RunTestWorkflow(t, testTracer)
	interceptortest.AssertSpanPropagation(t, testTracer)
}
func TestSpanName(t *testing.T) {
	// Start the mock tracer.
	mt := mocktracer.Start()
	defer mt.Stop()
	impl := NewTracer(TracerOptions{})
	testTracer := testTracer{
		Tracer: impl,
		mt:     mt,
	}
	interceptortest.RunTestWorkflow(t, testTracer)
	// Ensure the naming scheme follows "temporal.${operation}"
	require.Equal(t, "temporal.ValidateUpdate", testTracer.FinishedSpans()[0].Name)
	require.Equal(t, "temporal.HandleUpdate", testTracer.FinishedSpans()[1].Name)
	require.Equal(t, "temporal.RunWorkflow", testTracer.FinishedSpans()[2].Name)

}
func Test_tracerImpl_genSpanID(t1 *testing.T) {
	tests := []struct {
		name  string
		runId string
		want  uint64
	}{
		{
			name:  "Test always the same",
			runId: "afd160fc-2591-42fa-ad33-3c8f80084961",
			want:  11306945927996332141,
		},
		{
			name:  "Different runId",
			runId: "0",
			want:  12638153115695167471,
		},
	}
	for _, tt := range tests {
		t1.Run(tt.name, func(t1 *testing.T) {
			// Ensure that if we generate spans for two different consecutive runs, they are consistent
			// given the same input parameters (runId)
			if first := genSpanID(tt.runId); first != tt.want {
				t1.Errorf("genSpanID() = %v, want %v", first, tt.want)
				if second := genSpanID(tt.runId); second != first {
					t1.Errorf("first genSpanID() = %v, second genSpanID() = %v. Subsequent invocations MUST return the same result", first, second)
				}
			}
		})
	}
}
func Test_OnFinishOption(t *testing.T) {
	mt := mocktracer.Start()
	defer mt.Stop()

	onFinish := func(options *interceptor.TracerFinishSpanOptions) []tracer.FinishOption {
		var finishOpts []tracer.FinishOption

		if err := options.Error; strings.Contains(err.Error(), "ignore me") {
			finishOpts = append(finishOpts, tracer.WithError(err))
		}

		return finishOpts
	}

	impl := NewTracer(TracerOptions{OnFinish: onFinish})
	trc := testTracer{
		Tracer: impl,
		mt:     mt,
	}
	interceptortest.RunTestWorkflowWithError(t, trc)

	spans := trc.FinishedSpans()

	require.Len(t, spans, 1)
	require.Equal(t, "temporal.RunWorkflow", spans[0].Name)
}

func setCustomSpanTagWorkflow(ctx workflow.Context) error {
	span, ok := SpanFromWorkflowContext(ctx)

	if !ok {
		return errors.New("Did not find span in workflow context")
	}

	span.SetTag("testTag", "testValue")
	return nil
}

func Test_SpanFromWorkflowContext(t *testing.T) {
	// Start the mock tracer.
	mt := mocktracer.Start()
	defer mt.Stop()

	var suite testsuite.WorkflowTestSuite
	env := suite.NewTestWorkflowEnvironment()
	env.RegisterWorkflow(setCustomSpanTagWorkflow)

	impl := NewTracer(TracerOptions{})
	testTracer := testTracer{
		Tracer: impl,
		mt:     mt,
	}

	// Set tracer interceptor
	env.SetWorkerOptions(worker.Options{
		Interceptors: []interceptor.WorkerInterceptor{interceptor.NewTracingInterceptor(testTracer)},
	})

	env.ExecuteWorkflow(setCustomSpanTagWorkflow)

	require.True(t, env.IsWorkflowCompleted())
	testSpan := mt.FinishedSpans()[0]
	require.Equal(t, "testValue", testSpan.Tag("testTag"))
}

func Test_Options(t *testing.T) {
	impl := NewTracer(TracerOptions{
		DisableSignalTracing:    true,
		DisableQueryTracing:     true,
		DisableUpdateTracing:    true,
		AllowInvalidParentSpans: true,
	})

	opts := impl.Options()
	require.True(t, opts.DisableSignalTracing)
	require.True(t, opts.DisableQueryTracing)
	require.True(t, opts.DisableUpdateTracing)
	require.True(t, opts.AllowInvalidParentSpans)
}

func Test_StartSpan_UnknownParentType(t *testing.T) {
	mt := mocktracer.Start()
	defer mt.Stop()

	impl := NewTracer(TracerOptions{})

	// Create a span with an unknown parent type - should create a root span
	// for backwards compatibility with v1 behavior
	span, err := impl.StartSpan(&interceptor.TracerStartSpanOptions{
		Parent:    "invalid-parent-type", // string is not a valid parent type
		Operation: "test",
		Name:      "test-span",
	})

	require.NoError(t, err)
	require.NotNil(t, span)
}

func Test_UnmarshalSpan(t *testing.T) {
	mt := mocktracer.Start()
	defer mt.Stop()

	impl := NewTracer(TracerOptions{})

	t.Run("empty map returns nil without error", func(t *testing.T) {
		span, err := impl.UnmarshalSpan(map[string]string{})
		require.NoError(t, err)
		require.Nil(t, span)
	})

	t.Run("valid span context is unmarshaled", func(t *testing.T) {
		// Create a span and marshal it
		rootSpan := tracer.StartSpan("test-root")
		carrier := tracer.TextMapCarrier{}
		err := tracer.Inject(rootSpan.Context(), carrier)
		require.NoError(t, err)
		rootSpan.Finish()

		// Unmarshal it back
		span, err := impl.UnmarshalSpan(carrier)
		require.NoError(t, err)
		require.NotNil(t, span)
	})
}

func Test_MarshalSpan(t *testing.T) {
	mt := mocktracer.Start()
	defer mt.Stop()

	impl := NewTracer(TracerOptions{})

	// Create a span using StartSpan
	span, err := impl.StartSpan(&interceptor.TracerStartSpanOptions{
		Operation: "test",
		Name:      "test-span",
	})
	require.NoError(t, err)

	// Marshal it
	carrier, err := impl.MarshalSpan(span)
	require.NoError(t, err)
	require.NotEmpty(t, carrier)

	// Verify it can be unmarshaled
	unmarshaledSpan, err := impl.UnmarshalSpan(carrier)
	require.NoError(t, err)
	require.NotNil(t, unmarshaledSpan)
}
