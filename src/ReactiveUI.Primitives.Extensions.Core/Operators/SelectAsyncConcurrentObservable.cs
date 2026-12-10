// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Extensions.Operators;

/// <summary>Queues asynchronous projections with bounded concurrency and emits results in completion order.</summary>
/// <typeparam name = "TSource">The type of elements in the source sequence.</typeparam>
/// <typeparam name = "TResult">The type of the result of the asynchronous operation.</typeparam>
/// <remarks>Selector failure terminates immediately; source completion waits for queued projections to finish.</remarks>
[System.Diagnostics.DebuggerDisplay("SelectAsyncConcurrentObservable<{typeof(TSource).Name,nq},{typeof(TResult).Name,nq}>: MaxConcurrency = {_maxConcurrency}")]
public sealed class SelectAsyncConcurrentObservable<TSource, TResult> : IObservable<TResult>
{
    /// <summary>The source observable.</summary>
    private readonly IObservable<TSource> _source;

    /// <summary>The asynchronous projection function.</summary>
    private readonly Func<TSource, Task<TResult>> _selector;

    /// <summary>The maximum number of concurrent operations.</summary>
    private readonly int _maxConcurrency;

    /// <summary>The most source values that may wait for a free concurrency slot.</summary>
    private readonly int _maxPending;

    /// <summary>Initializes a new instance of the <see cref="SelectAsyncConcurrentObservable{TSource, TResult}"/> class.</summary>
    /// <param name = "source">The source observable.</param>
    /// <param name = "selector">The asynchronous projection function.</param>
    /// <param name = "maxConcurrency">The maximum number of concurrent operations.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxConcurrency"/> is zero or negative.</exception>
    /// <remarks>At most 65,536 source values may wait for a free slot; one more ends the sequence with an error.</remarks>
    public SelectAsyncConcurrentObservable(IObservable<TSource> source, Func<TSource, Task<TResult>> selector, int maxConcurrency)
        : this(source, selector, maxConcurrency, PendingLimits.DefaultMaxPending)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SelectAsyncConcurrentObservable{TSource, TResult}"/> class.</summary>
    /// <param name = "source">The source observable.</param>
    /// <param name = "selector">The asynchronous projection function.</param>
    /// <param name = "maxConcurrency">The maximum number of concurrent operations.</param>
    /// <param name = "maxPending">
    /// The most source values that may wait for a free slot, or <see langword="null"/> for no limit. One more value ends
    /// the sequence with an <see cref="InvalidOperationException"/>.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxConcurrency"/> or <paramref name="maxPending"/> is zero or negative.</exception>
    public SelectAsyncConcurrentObservable(
        IObservable<TSource> source,
        Func<TSource, Task<TResult>> selector,
        int maxConcurrency,
        int? maxPending)
    {
        // A limit below one never starts a projection, so values would queue forever and the sequence never ends.
        ArgumentOutOfRangeExceptionHelper.ThrowIfNegativeOrZero(maxConcurrency);
        _source = source;
        _selector = selector;
        _maxConcurrency = maxConcurrency;
        _maxPending = PendingLimits.Resolve(maxPending, nameof(maxPending));
    }

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<TResult> observer)
    {
        InvalidOperationExceptionHelper.ThrowIfNull(_source);
        InvalidOperationExceptionHelper.ThrowIfNull(_selector);
        ArgumentExceptionHelper.ThrowIfNull(observer);
        SelectAsyncConcurrentSink sink = new(observer, _selector, _maxConcurrency, _maxPending);
        sink.Attach(_source.Subscribe(sink));
        return sink;
    }

    /// <summary>Processes source values and owns the subscription state.</summary>
    /// <param name = "downstream">The downstream observer.</param>
    /// <param name = "selector">The asynchronous operation.</param>
    /// <param name = "maxConcurrency">The maximum concurrency.</param>
    /// <param name = "maxPending">The most source values that may wait for a free slot.</param>
    /// <remarks>The gate only guards the queue and the counters; the selector and the observer run without it held.</remarks>
    internal sealed class SelectAsyncConcurrentSink(
        IObserver<TResult> downstream,
        Func<TSource, Task<TResult>> selector,
        int maxConcurrency,
        int maxPending) : IObserver<TSource>, IDisposable
    {
        /// <summary>Guards the queue and the counters; never held while the selector or the observer runs.</summary>
        private readonly Lock _gate = new();

        /// <summary>Queue of values to process.</summary>
        private readonly Queue<TSource> _queue = new();

        /// <summary>Serializes downstream deliveries.</summary>
        private SerializedDelivery<TResult> _delivery = new();

        /// <summary>Upstream subscription handle.</summary>
        private IDisposable? _subscription;

        /// <summary>The number of currently running async operations.</summary>
        private int _running;

        /// <summary>Whether the source has completed.</summary>
        private bool _done;

        /// <summary>Whether the sink has been disposed.</summary>
        private bool _disposed;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnNext(TSource value) => _ = OnNextAsync(value);

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            lock (_gate)
            {
                if (_done || _disposed)
                {
                    return;
                }

                _done = true;
                _queue.Clear();
                _ = _delivery.PostError(error);
            }

            Flush();
        }

        /// <inheritdoc/>
        public void OnCompleted()
        {
            lock (_gate)
            {
                if (_done || _disposed)
                {
                    return;
                }

                _done = true;
                if (_running == 0 && _queue.Count == 0)
                {
                    _ = _delivery.PostCompleted();
                }
            }

            Flush();
        }

        /// <inheritdoc/>
        public void Dispose()
        {
            lock (_gate)
            {
                _disposed = true;
                _queue.Clear();
            }

            SinkSubscription.Dispose(ref _subscription);
        }

        /// <summary>Attaches the upstream subscription handle.</summary>
        /// <param name="subscription">The upstream subscription handle.</param>
        internal void Attach(IDisposable? subscription)
        {
            if (subscription is not null)
            {
                SinkSubscription.Set(ref _subscription, subscription);
            }
        }

        /// <summary>Queues the value and starts as many operations as the concurrency limit allows.</summary>
        /// <param name = "value">The source value.</param>
        /// <returns>The processing task, or a completed task when no work starts.</returns>
        internal Task OnNextAsync(TSource value)
        {
            bool overflowed;
            lock (_gate)
            {
                if (_done || _disposed)
                {
                    return Task.CompletedTask;
                }

                overflowed = _queue.Count >= maxPending;
                if (overflowed)
                {
                    _done = true;
                    _queue.Clear();
                    _ = _delivery.PostError(PendingLimits.Overflow(maxPending));
                }
                else
                {
                    _queue.Enqueue(value);
                }
            }

            if (!overflowed)
            {
                return StartQueued();
            }

            Flush();
            return Task.CompletedTask;
        }

        /// <summary>Starts queued values up to the concurrency limit, invoking the selector outside the gate.</summary>
        /// <returns>The last operation started, or a completed task when the queue cannot advance.</returns>
        private Task StartQueued()
        {
            var processing = Task.CompletedTask;
            while (TryTakeNext(out var value))
            {
                processing = ProcessAsync(value);
            }

            return processing;
        }

        /// <summary>Claims the next queued value when a concurrency slot is free.</summary>
        /// <param name="value">The claimed value.</param>
        /// <returns><see langword="true"/> when a value was claimed.</returns>
        private bool TryTakeNext(out TSource value)
        {
            lock (_gate)
            {
                if (_running >= maxConcurrency || _queue.Count == 0)
                {
                    value = default!;
                    return false;
                }

                value = _queue.Dequeue();
                _running++;
                return true;
            }
        }

        /// <summary>Awaits the selector, emits its result, then starts queued work or completes the sequence.</summary>
        /// <param name = "value">The value to project.</param>
        /// <returns>A task representing the operation.</returns>
        private async Task ProcessAsync(TSource value)
        {
            try
            {
                var result = await selector(value).ConfigureAwait(false);
                lock (_gate)
                {
                    if (!_disposed)
                    {
                        _ = _delivery.Post(result);
                    }
                }

                Flush();
            }
            catch (Exception ex)
            {
                lock (_gate)
                {
                    if (!_disposed)
                    {
                        _done = true;
                        _queue.Clear();
                        _ = _delivery.PostError(ex);
                    }
                }

                Flush();
            }
            finally
            {
                var startNext = false;
                lock (_gate)
                {
                    _running--;
                    if (!_disposed)
                    {
                        if (_done && _running == 0 && _queue.Count == 0)
                        {
                            _ = _delivery.PostCompleted();
                        }
                        else
                        {
                            startNext = true;
                        }
                    }
                }

                Flush();
                if (startNext)
                {
                    _ = StartQueued();
                }
            }
        }

        /// <summary>Delivers the queued notifications on the calling thread, or hands them to the thread already delivering.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        private void Flush() => _delivery.Flush(new PendingDrain(this));

        /// <summary>Delivers the queued notifications to the downstream observer.</summary>
        private void DrainPending()
        {
            try
            {
                if (_delivery.DrainTo(downstream))
                {
                    SinkSubscription.Dispose(ref _subscription);
                }
            }
            catch
            {
                Dispose();
                throw;
            }
        }

        /// <summary>Drains this sink's queued notifications for the delivery gate.</summary>
        /// <param name="Owner">The sink.</param>
        private readonly record struct PendingDrain(SelectAsyncConcurrentSink Owner) : IDrainTarget
        {
            /// <inheritdoc/>
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void Drain() => Owner.DrainPending();
        }
    }
}
