package gbuffer

import "context"

type Sinker[T any] func(context.Context, T) error

type Middleware[T any] func(Sinker[T]) Sinker[T]

func Use[T any](sink Sinker[T], middleware ...Middleware[T]) Sinker[T] {
	for i := len(middleware) - 1; i >= 0; i-- {
		sink = middleware[i](sink)
	}
	return sink
}

type AddFunc[T any] func(context.Context, T) error

type AddMiddleware[T any] func(AddFunc[T]) AddFunc[T]

type AggregateAddFunc[K comparable, V any] func(context.Context, K, V) error

type AggregateAddMiddleware[K comparable, V any] func(AggregateAddFunc[K, V]) AggregateAddFunc[K, V]
