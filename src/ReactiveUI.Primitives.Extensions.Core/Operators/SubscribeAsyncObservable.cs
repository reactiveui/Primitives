// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Extensions.Internal;
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Extensions.Operators;

/// <summary>Queues source values and invokes the asynchronous handler one value at a time.</summary>
/// <typeparam name="T">The type of elements in the source sequence.</typeparam>
/// <remarks>
/// A source error or handler failure invokes the error callback once, drops queued values and stops processing.
/// Completion waits for queued values; disposal drops them and unsubscribes. Values that arrive while a handler runs
/// wait in a queue whose size is limited, by default to 65,536; one more value ends processing with an error.
/// The gate only guards the queue and flags; every handler and callback runs after it is released.
/// </remarks>
[System.Diagnostics.DebuggerDisplay("SubscribeAsyncObservable: Queued = {_queue.Count}, Processing = {_isProcessing}, Done = {_done}")]
public sealed class SubscribeAsyncObservable<T> : IDisposable
{
    /// <summary>The gate for state access.</summary>
    private readonly Lock _gate = new();

    /// <summary>Queue of values to process.</summary>
    private readonly Queue<T> _queue = new();

    /// <summary>The most values that may wait while a handler runs.</summary>
    private readonly int _maxPending;

    /// <summary>The asynchronous element handler.</summary>
    private readonly Func<T, ValueTask> _onNext;

    /// <summary>The error handler.</summary>
    private readonly Action<Exception>? _onError;

    /// <summary>The completion handler.</summary>
    private readonly Action? _onCompleted;

    /// <summary>Whether an async operation is currently in progress.</summary>
    private bool _isProcessing;

    /// <summary>Whether the source has finished, by completion or error.</summary>
    private bool _done;

    /// <summary>Whether an error was routed to the error callback; queued values and completion are dropped after it.</summary>
    private bool _faulted;

    /// <summary>Whether the sink has been disposed.</summary>
    private bool _disposed;

    /// <summary>The subscription to the source sequence.</summary>
    private IDisposable? _subscription;

    /// <summary>Initializes a new instance of the <see cref="SubscribeAsyncObservable{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="onNext">The asynchronous element handler.</param>
    public SubscribeAsyncObservable(IObservable<T> source, Func<T, ValueTask> onNext)
        : this(source, onNext, null, null)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SubscribeAsyncObservable{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="onNext">The asynchronous element handler.</param>
    /// <param name="onError">The error handler.</param>
    public SubscribeAsyncObservable(
        IObservable<T> source,
        Func<T, ValueTask> onNext,
        Action<Exception> onError)
        : this(source, onNext, onError, null)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SubscribeAsyncObservable{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="onNext">The asynchronous element handler.</param>
    /// <param name="onCompleted">The completion handler.</param>
    public SubscribeAsyncObservable(
        IObservable<T> source,
        Func<T, ValueTask> onNext,
        Action onCompleted)
        : this(source, onNext, null, onCompleted)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SubscribeAsyncObservable{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="onNext">The asynchronous element handler.</param>
    /// <param name="onError">The error handler.</param>
    /// <param name="onCompleted">The completion handler.</param>
    /// <remarks>At most 65,536 values may wait while a handler runs; one more raises an error.</remarks>
    public SubscribeAsyncObservable(
        IObservable<T> source,
        Func<T, ValueTask> onNext,
        Action<Exception>? onError,
        Action? onCompleted)
        : this(source, onNext, onError, onCompleted, PendingLimits.DefaultMaxPending)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="SubscribeAsyncObservable{T}"/> class.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="onNext">The asynchronous element handler.</param>
    /// <param name="onError">The error handler.</param>
    /// <param name="onCompleted">The completion handler.</param>
    /// <param name="maxPending">
    /// The most values that may wait while a handler runs, or <see langword="null"/> for no limit. One more value
    /// sends an <see cref="InvalidOperationException"/> to the error handler and unsubscribes from the source.
    /// </param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPending"/> is zero or negative.</exception>
    public SubscribeAsyncObservable(
        IObservable<T> source,
        Func<T, ValueTask> onNext,
        Action<Exception>? onError,
        Action? onCompleted,
        int? maxPending)
    {
        _maxPending = PendingLimits.Resolve(maxPending, nameof(maxPending));
        _onNext = onNext;
        _onError = onError;
        _onCompleted = onCompleted;
        SinkSubscription.Set(ref _subscription, source.SubscribeCallbacks(OnNext, OnError, OnCompleted));
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        lock (_gate)
        {
            _disposed = true;
        }

        SinkSubscription.Dispose(ref _subscription);
    }

    /// <summary>Queues a source value and returns the operation started by it.</summary>
    /// <param name="value">The source value.</param>
    /// <returns>The processing task, or a completed task if no work starts.</returns>
    internal Task OnNextAsync(T value)
    {
        bool overflowed;
        lock (_gate)
        {
            if (_done || _disposed)
            {
                return Task.CompletedTask;
            }

            overflowed = _queue.Count >= _maxPending;
            if (overflowed)
            {
                _done = true;
                _faulted = true;
                _queue.Clear();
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

        SinkSubscription.Dispose(ref _subscription);
        _onError?.Invoke(PendingLimits.Overflow(_maxPending));
        return Task.CompletedTask;
    }

    /// <summary>Queues a source value.</summary>
    /// <param name="value">The source value.</param>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    private void OnNext(T value) => _ = OnNextAsync(value);

    /// <summary>Routes a source error to the error callback and stops processing the queue.</summary>
    /// <param name="error">The error that occurred.</param>
    private void OnError(Exception error)
    {
        lock (_gate)
        {
            if (_done || _disposed)
            {
                return;
            }

            _done = true;
            _faulted = true;
            _queue.Clear();
        }

        _onError?.Invoke(error);
    }

    /// <summary>Marks the source finished and runs the completion callback when no handler is in flight.</summary>
    private void OnCompleted()
    {
        lock (_gate)
        {
            if (_done || _disposed)
            {
                return;
            }

            _done = true;
            if (_isProcessing)
            {
                return;
            }
        }

        _onCompleted?.Invoke();
    }

    /// <summary>Runs the handler for queued values in turn, invoking the completion callback when the queue empties after the source finishes.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous operation.</returns>
    private async Task ProcessNextAsync()
    {
        bool complete;
        while (TryTakeNext(out var value, out complete))
        {
            try
            {
                await _onNext(value).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                FailProcessing(ex);
                return;
            }
        }

        if (complete)
        {
            _onCompleted?.Invoke();
        }
    }

    /// <summary>Takes the next queued value, or stops processing and reports whether the completion callback is due.</summary>
    /// <param name="value">The dequeued value, when one was taken.</param>
    /// <param name="complete">Whether the source finished and the completion callback should run.</param>
    /// <returns><see langword="true"/> when a value was taken; otherwise, <see langword="false"/>.</returns>
    private bool TryTakeNext(out T value, out bool complete)
    {
        lock (_gate)
        {
            if (_disposed || _faulted || _queue.Count == 0)
            {
                _isProcessing = false;
                complete = _done && !_disposed && !_faulted;
                value = default!;
                return false;
            }

            complete = false;
            value = _queue.Dequeue();
            return true;
        }
    }

    /// <summary>Stops processing after a handler failure and routes the failure to the error callback unless disposed or already faulted.</summary>
    /// <param name="error">The handler failure.</param>
    private void FailProcessing(Exception error)
    {
        bool notify;
        lock (_gate)
        {
            notify = !_disposed && !_faulted;
            _done |= notify;
            _faulted |= notify;
            _queue.Clear();
            _isProcessing = false;
        }

        if (notify)
        {
            _onError?.Invoke(error);
        }
    }
}
