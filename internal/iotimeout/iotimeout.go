package iotimeout

import (
	"context"
	"fmt"
	"time"
)

type result[T any] struct {
	v   T
	err error
}

func Do[T any](parent context.Context, timeout time.Duration, op string, fn func(ctx context.Context) (T, error)) (T, error) {
	var zero T
	if timeout <= 0 {
		return fn(parent)
	}

	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()

	ch := make(chan result[T], 1)
	go func() {
		v, err := fn(ctx)
		ch <- result[T]{v: v, err: err}
	}()

	select {
	case <-ctx.Done():
		return zero, fmt.Errorf("%s: %w", op, ctx.Err())
	case res := <-ch:
		return res.v, res.err
	}
}

func DoVoid(parent context.Context, timeout time.Duration, op string, fn func(ctx context.Context) error) error {
	_, err := Do(parent, timeout, op, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, fn(ctx)
	})
	return err
}
