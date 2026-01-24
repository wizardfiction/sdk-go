// Package tracing provides Datadog tracing utilities
package tracing

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"strings"

	"github.com/DataDog/dd-trace-go/v2/ddtrace/tracer"

	"go.temporal.io/sdk/interceptor"
	"go.temporal.io/sdk/log"
	"go.temporal.io/sdk/workflow"
)

// TracerOptions are options provided to NewInterceptor
type TracerOptions struct {
	// DisableSignalTracing can be set to disable signal tracing.
	DisableSignalTracing bool

	// DisableQueryTracing can be set to disable query tracing.
	DisableQueryTracing bool

	// DisableUpdateTracing can be set to disable update tracing.
	DisableUpdateTracing bool

	// AllowInvalidParentSpans will swallow errors if the parent span cannot be
	// deserialized. This is useful during library migrations where headers may
	// be in an unexpected format.
	AllowInvalidParentSpans bool

	// OnFinish sets finish options.
	// If unset, this will use [tracer.WithError]
	// in case [interceptor.TracerFinishSpanOptions.Error] is non-nil and not [workflow.IsContinueAsNewError].
	OnFinish func(options *interceptor.TracerFinishSpanOptions) []tracer.FinishOption
}

// NewTracingInterceptor convenience method that wraps NewTracer with a tracing interceptor.
func NewTracingInterceptor(opts TracerOptions) interceptor.Interceptor {
	return interceptor.NewTracingInterceptor(NewTracer(opts))
}

// NewTracer creates an interceptor for setting on client options
// that implements Datadog tracing for workflows.
func NewTracer(opts TracerOptions) interceptor.Tracer {
	if opts.OnFinish == nil {
		opts.OnFinish = func(options *interceptor.TracerFinishSpanOptions) []tracer.FinishOption {
			if err := options.Error; err != nil && !workflow.IsContinueAsNewError(err) {
				return []tracer.FinishOption{tracer.WithError(err)}
			}
			return nil
		}
	}

	return &tracerImpl{opts: opts}
}

type contextKey string

const (
	activeSpanContextKey contextKey = "dd_trace_span"
	headerKey                       = string(activeSpanContextKey)
)

type tracerImpl struct {
	interceptor.BaseTracer
	opts TracerOptions
}

func (t *tracerImpl) Options() interceptor.TracerOptions {
	return interceptor.TracerOptions{
		SpanContextKey:          activeSpanContextKey,
		HeaderKey:               headerKey,
		DisableSignalTracing:    t.opts.DisableSignalTracing,
		DisableQueryTracing:     t.opts.DisableQueryTracing,
		DisableUpdateTracing:    t.opts.DisableUpdateTracing,
		AllowInvalidParentSpans: t.opts.AllowInvalidParentSpans,
	}
}

func (t *tracerImpl) UnmarshalSpan(m map[string]string) (interceptor.TracerSpanRef, error) {
	var carrier tracer.TextMapCarrier = m
	ctx, err := tracer.Extract(carrier)
	if err != nil {
		if errors.Is(err, tracer.ErrSpanContextNotFound) {
			// If there is no span, return nothing, but don't error out. This is
			// a legitimate place where a span does not exist in the headers
			return nil, nil
		}
		return nil, err
	}
	return &tracerSpanCtx{spanCtx: ctx}, nil
}

func (t *tracerImpl) MarshalSpan(span interceptor.TracerSpan) (map[string]string, error) {
	carrier := tracer.TextMapCarrier{}
	if err := tracer.Inject(span.(*tracerSpan).span.Context(), carrier); err != nil {
		return nil, err
	}
	return carrier, nil
}

func (t *tracerImpl) SpanFromContext(ctx context.Context) interceptor.TracerSpan {
	span, ok := tracer.SpanFromContext(ctx)
	if !ok {
		return nil
	}
	return &tracerSpan{onFinish: t.opts.OnFinish, span: span}
}

func (t *tracerImpl) ContextWithSpan(ctx context.Context, span interceptor.TracerSpan) context.Context {
	return tracer.ContextWithSpan(ctx, span.(*tracerSpan).span)
}

// SpanFromWorkflowContext extracts the DataDog Span object from the workflow context.
func SpanFromWorkflowContext(ctx workflow.Context) (*tracer.Span, bool) {
	val := ctx.Value(activeSpanContextKey)
	if span, ok := val.(*tracerSpan); ok {
		return span.span, true
	}
	return nil, false
}

func genSpanID(idempotencyKey string) uint64 {
	h := fnv.New64()
	// Write() always writes all bytes and never fails; the count and error result are for implementing io.Writer.
	_, _ = h.Write([]byte(idempotencyKey))
	return h.Sum64()
}

func (t *tracerImpl) StartSpan(options *interceptor.TracerStartSpanOptions) (interceptor.TracerSpan, error) {
	startOpts := []tracer.StartSpanOption{
		tracer.ResourceName(options.Name),
		tracer.StartTime(options.Time),
	}

	// Set a deterministic span ID for workflows which are long-running and cross process boundaries
	if options.IdempotencyKey != "" {
		startOpts = append(startOpts, tracer.WithSpanID(genSpanID(options.IdempotencyKey)))
	}

	// Add tags to start options
	for k, v := range options.Tags {
		// Display Temporal tags in a nested group in Datadog APM
		startOpts = append(startOpts, tracer.Tag("temporal."+strings.TrimPrefix(k, "temporal"), v))
	}

	// Handle parent span based on its type
	var span *tracer.Span
	switch parent := options.Parent.(type) {
	case *tracerSpan:
		// Use StartChild for direct span parenting - the idiomatic v2 approach
		span = parent.span.StartChild(t.SpanName(options), startOpts...)
	case *tracerSpanCtx:
		// For deserialized span contexts, use WithStartSpanConfig to set the parent
		startOpts = append(startOpts, tracer.WithStartSpanConfig(&tracer.StartSpanConfig{
			Parent: parent.spanCtx,
		}))
		span = tracer.StartSpan(t.SpanName(options), startOpts...)
	case nil:
		// No parent - start a new root span
		span = tracer.StartSpan(t.SpanName(options), startOpts...)
	default:
		// Unexpected parent type - start a root span to avoid breaking.
		// This maintains backwards compatibility with v1 behavior.
		span = tracer.StartSpan(t.SpanName(options), startOpts...)
	}

	return &tracerSpan{onFinish: t.opts.OnFinish, span: span}, nil
}

func (t *tracerImpl) GetLogger(logger log.Logger, ref interceptor.TracerSpanRef) log.Logger {
	spanRef, ok := ref.(*tracerSpan)
	if !ok {
		logger.Error(fmt.Sprintf("Error injecting TraceID in GetLogger: TracerSpanRef is type %T, expected *tracerSpan", ref))
		return logger
	}
	return log.With(logger, "dd.trace_id", spanRef.TraceID(), "dd.span_id", spanRef.SpanID())
}

func (t *tracerImpl) SpanName(options *interceptor.TracerStartSpanOptions) string {
	return "temporal." + options.Operation
}

// tracerSpan wraps a Datadog span to implement interceptor.TracerSpan
type tracerSpan struct {
	span     *tracer.Span
	onFinish func(options *interceptor.TracerFinishSpanOptions) []tracer.FinishOption
}

// tracerSpanCtx wraps a Datadog span context for deserialized spans
type tracerSpanCtx struct {
	spanCtx *tracer.SpanContext
}

func (t *tracerSpan) SpanID() uint64 {
	return t.span.Context().SpanID()
}

func (t *tracerSpan) TraceID() uint64 {
	return t.span.Context().TraceIDLower()
}

func (t *tracerSpan) ForeachBaggageItem(handler func(k string, v string) bool) {
	t.span.Context().ForeachBaggageItem(handler)
}

func (t *tracerSpan) Finish(options *interceptor.TracerFinishSpanOptions) {
	opts := t.onFinish(options)
	t.span.Finish(opts...)
}
