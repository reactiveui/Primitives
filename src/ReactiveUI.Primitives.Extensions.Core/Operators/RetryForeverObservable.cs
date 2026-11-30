// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Extensions.Operators;

/// <summary>Re-subscribes to the source indefinitely whenever it errors, discarding the error; values pass through and the source's completion ends the sequence.</summary>
/// <typeparam name="T">Element type.</typeparam>
/// <param name="source">Upstream source.</param>
public sealed class RetryForeverObservable<T>(IObservable<T> source) : IObservable<T>
{
    /// <summary>Creates an infinite retry sequence over <paramref name="source"/>, validating <paramref name="source"/> eagerly.</summary>
    /// <param name="source">Upstream source.</param>
    /// <returns>A retried observable sequence.</returns>
    public static RetryForeverObservable<T> Create(IObservable<T> source)
    {
        ArgumentExceptionHelper.ThrowIfNull(source);
        return new(source);
    }

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<T> observer)
    {
        InvalidOperationExceptionHelper.ThrowIfNull(source);
        ArgumentExceptionHelper.ThrowIfNull(observer);
        RetrySink sink = new(source, observer);
        sink.Start();
        return sink;
    }

    /// <summary>Sink that re-subscribes the source on every error.</summary>
    /// <param name="source">The source to re-subscribe on error.</param>
    /// <param name="downstream">The downstream observer.</param>
    private sealed class RetrySink(IObservable<T> source, IObserver<T> downstream) : IObserver<T>, IDisposable
    {
        /// <summary>Holds the current inner subscription; swapped on each resubscribe.</summary>
        private readonly SwapDisposable _inner = new();

        /// <summary>Latches to <c>1</c> on the first dispose so teardown is idempotent.</summary>
        private int _disposed;

        /// <summary>Counts the attempts started so far, to tell whether a newer attempt began during Subscribe.</summary>
        private int _generation;

        /// <summary>Begins the first subscription.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void Start() => Attach();

        /// <inheritdoc/>
        public void OnNext(T value)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            downstream.OnNext(value);
        }

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            _ = error;
            Attach();
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            downstream.OnCompleted();
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            _inner.Dispose();
        }

        /// <summary>Subscribes the source and keeps the subscription unless a newer attempt replaced it before Subscribe returned.</summary>
        private void Attach()
        {
            var generation = Interlocked.Increment(ref _generation);
            var subscription = source.Subscribe(this);

            // A source that fails inside Subscribe resubscribes re-entrantly before this call returns.
            // That newer attempt owns the slot; storing this finished one would dispose it and stall the sequence.
            if (generation == Volatile.Read(ref _generation))
            {
                _inner.Disposable = subscription;
            }
            else
            {
                subscription.Dispose();
            }
        }
    }
}
