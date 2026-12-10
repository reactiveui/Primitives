// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Extensions.Operators;

/// <summary>Queues asynchronous projections and emits results in source order.</summary>
/// <typeparam name = "TSource">The type of elements in the source sequence.</typeparam>
/// <typeparam name = "TResult">The type of the result of the asynchronous operation.</typeparam>
/// <remarks>Selector failure terminates immediately; source completion waits for queued projections to finish.</remarks>
[System.Diagnostics.DebuggerDisplay("SelectAsyncSequentialObservable<{typeof(TSource).Name,nq},{typeof(TResult).Name,nq}>")]
public sealed class SelectAsyncSequentialObservable<TSource, TResult> : IObservable<TResult>
{
    /// <summary>The source observable.</summary>
    private readonly IObservable<TSource> _source;

    /// <summary>The asynchronous projection, given a token that fires when the subscription is disposed.</summary>
    private readonly Func<TSource, CancellationToken, Task<TResult>>? _selector;

    /// <summary>The most source values that may wait while a projection runs.</summary>
    private readonly int _maxPending;

    /// <summary>Initializes a new instance of the <see cref="SelectAsyncSequentialObservable{TSource, TResult}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="selector">The asynchronous projection function.</param>
    /// <remarks>At most 65,536 source values may wait while a projection runs; one more ends the sequence with an error.</remarks>
    public SelectAsyncSequentialObservable(IObservable<TSource> source, Func<TSource, Task<TResult>> selector)
        : this(source, selector, PendingLimits.DefaultMaxPending)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SelectAsyncSequentialObservable{TSource, TResult}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="selector">The asynchronous projection function.</param>
    /// <param name="maxPending">
    /// The most source values that may wait while a projection runs, or <see langword="null"/> for no limit. One more
    /// value ends the sequence with an <see cref="InvalidOperationException"/>.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
    public SelectAsyncSequentialObservable(IObservable<TSource> source, Func<TSource, Task<TResult>> selector, int? maxPending)
    {
        _source = source;
        _selector = selector is null ? null : (value, _) => selector(value);
        _maxPending = PendingLimits.Resolve(maxPending, nameof(maxPending));
    }

    /// <summary>Initializes a new instance of the <see cref="SelectAsyncSequentialObservable{TSource, TResult}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="selector">The asynchronous projection function. Its token fires when the subscription is disposed.</param>
    /// <remarks>At most 65,536 source values may wait while a projection runs; one more ends the sequence with an error.</remarks>
    public SelectAsyncSequentialObservable(IObservable<TSource> source, Func<TSource, CancellationToken, Task<TResult>> selector)
        : this(source, selector, PendingLimits.DefaultMaxPending)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SelectAsyncSequentialObservable{TSource, TResult}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="selector">The asynchronous projection function. Its token fires when the subscription is disposed.</param>
    /// <param name="maxPending">
    /// The most source values that may wait while a projection runs, or <see langword="null"/> for no limit. One more
    /// value ends the sequence with an <see cref="InvalidOperationException"/>.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
    public SelectAsyncSequentialObservable(
        IObservable<TSource> source,
        Func<TSource, CancellationToken, Task<TResult>> selector,
        int? maxPending)
    {
        _source = source;
        _selector = selector;
        _maxPending = PendingLimits.Resolve(maxPending, nameof(maxPending));
    }

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<TResult> observer)
    {
        InvalidOperationExceptionHelper.ThrowIfNull(_source);
        InvalidOperationExceptionHelper.ThrowIfNull(_selector);
        ArgumentExceptionHelper.ThrowIfNull(observer);
        SelectAsyncSequentialSink sink = new(observer, _selector, _maxPending);
        sink.Attach(_source.Subscribe(sink));
        return sink;
    }

    /// <summary>Processes source values and owns the subscription state.</summary>
    /// <param name = "downstream">The downstream observer.</param>
    /// <param name = "selector">The asynchronous operation.</param>
    /// <param name = "maxPending">The most source values that may wait while a projection runs.</param>
    /// <remarks>The gate only guards the queue and the flags; the selector and the observer run without it held.</remarks>
    internal sealed class SelectAsyncSequentialSink(
        IObserver<TResult> downstream,
        Func<TSource, CancellationToken, Task<TResult>> selector,
        int maxPending) : IObserver<TSource>, IDisposable
    {
        /// <summary>Guards the queue and the flags; never held while the selector or the observer runs.</summary>
        private readonly Lock _gate = new();

        /// <summary>Cancelled when the subscription is disposed, so an in-flight projection can stop.</summary>
        private readonly CancellationTokenSource _cancellation = new();

        /// <summary>Queue of values to process.</summary>
        private readonly Queue<TSource> _queue = new();

        /// <summary>Serializes downstream deliveries.</summary>
        private SerializedDelivery<TResult> _delivery = new();

        /// <summary>Upstream subscription handle.</summary>
        private IDisposable? _subscription;

        /// <summary>Whether an async operation is currently in progress.</summary>
        private bool _isProcessing;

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
                if (!_isProcessing)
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
                if (_disposed)
                {
                    return;
                }

                _disposed = true;
                _queue.Clear();
            }

            _cancellation.Cancel();
            _cancellation.Dispose();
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

        /// <summary>Queues the value and starts the drain loop when no operation is running.</summary>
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
                    if (_isProcessing)
                    {
                        return Task.CompletedTask;
                    }

                    _isProcessing = true;
                }
            }

            if (!overflowed)
            {
                return ProcessNextAsync();
            }

            Flush();
            return Task.CompletedTask;
        }

        /// <summary>Projects queued values one at a time, completing the sequence when the queue empties after the source finishes.</summary>
        /// <returns>A task representing the operation.</returns>
        private async Task ProcessNextAsync()
        {
            while (TryTakeNext(out var value, out var token))
            {
                try
                {
                    var result = await selector(value, token).ConfigureAwait(false);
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

                        _isProcessing = false;
                    }

                    Flush();
                    return;
                }
            }

            Flush();
        }

        /// <summary>Takes the next queued value, or ends the drain and queues completion once the source has finished.</summary>
        /// <param name="value">The taken value.</param>
        /// <param name="token">The cancellation token captured before disposal can tear down the source.</param>
        /// <returns><see langword="true"/> when a value was taken.</returns>
        private bool TryTakeNext(out TSource value, out CancellationToken token)
        {
            lock (_gate)
            {
                if (_disposed || _queue.Count == 0)
                {
                    _isProcessing = false;
                    if (_done && !_disposed)
                    {
                        _ = _delivery.PostCompleted();
                    }

                    value = default!;
                    token = default;
                    return false;
                }

                value = _queue.Dequeue();
                token = _cancellation.Token;
                return true;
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
        private readonly record struct PendingDrain(SelectAsyncSequentialSink Owner) : IDrainTarget
        {
            /// <inheritdoc/>
            [MethodImpl(MethodImplOptions.AggressiveInlining)]
            public void Drain() => Owner.DrainPending();
        }
    }
}
