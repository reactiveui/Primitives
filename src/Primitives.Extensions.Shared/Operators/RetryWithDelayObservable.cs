// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Disposables;

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Extensions.Reactive.Operators;
#else
namespace ReactiveUI.Primitives.Extensions.Operators;
#endif

/// <summary>Retries the source observable sequence upon error, with a delay selected by a function.</summary>
/// <typeparam name="T">The type of elements in the source sequence.</typeparam>
/// <param name="source">The source observable.</param>
/// <param name="retryCount">The maximum number of retries.</param>
/// <param name="delaySelector">A function to select the delay for each retry attempt.</param>
/// <param name="sequencer">The sequencer timing retry delays; <c>null</c> uses the default sequencer.</param>
public sealed class RetryWithDelayObservable<T>(
    IObservable<T> source,
    int retryCount,
    Func<int, TimeSpan> delaySelector,
    ISequencer? sequencer) : IObservable<T>
{
    /// <summary>Initializes a new instance of the <see cref="RetryWithDelayObservable{T}"/> class using <see cref="Sequencer.Default"/>.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="retryCount">The maximum number of retries.</param>
    /// <param name="delaySelector">A function to select the delay for each retry attempt.</param>
    public RetryWithDelayObservable(
        IObservable<T> source,
        int retryCount,
        Func<int, TimeSpan> delaySelector)
        : this(source, retryCount, delaySelector, null)
    {
    }

    /// <summary>Creates a sequence that retries indefinitely after a fixed <paramref name="delay"/>.</summary>
    /// <param name="source">The source observable.</param>
    /// <param name="delay">The delay before each retry.</param>
    /// <returns>A retried observable sequence.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static RetryWithDelayObservable<T> CreateForever(IObservable<T> source, TimeSpan delay) =>
        new(source, int.MaxValue, _ => delay, null);

    /// <inheritdoc/>
    public IDisposable Subscribe(IObserver<T> observer)
    {
        InvalidOperationExceptionHelper.ThrowIfNull(source);
        InvalidOperationExceptionHelper.ThrowIfNull(delaySelector);
        ArgumentExceptionHelper.ThrowIfNull(observer);

        RetryWithDelaySink sink = new(observer, source, retryCount, delaySelector, sequencer ?? Sequencer.Default);
        sink.Run();
        return sink;
    }

    /// <summary>Sink that manages retries with a custom delay selector.</summary>
    /// <param name="downstream">The downstream observer.</param>
    /// <param name="source">The source observable.</param>
    /// <param name="maxRetries">The maximum number of retries.</param>
    /// <param name="delaySelector">The delay selector.</param>
    /// <param name="scheduler">The scheduler used to time retry delays.</param>
    /// <remarks>
    /// The retry count is advanced only by the source's serialized notifications, so no lock is needed; the observer, the
    /// delay selector and the source subscription all run without one.
    /// </remarks>
    internal sealed class RetryWithDelaySink(
        IObserver<T> downstream,
        IObservable<T> source,
        int maxRetries,
        Func<int, TimeSpan> delaySelector,
        ISequencer scheduler) : IObserver<T>, IDisposable
    {
        /// <summary>The subscription to the source sequence; each attempt disposes the one it replaces.</summary>
        private readonly SwapDisposable _subscription = new();

        /// <summary>The pending retry timer, held separately so re-subscribing never displaces a retry that has not fired.</summary>
        private readonly SwapDisposable _retryTimer = new();

        /// <summary>The number of retries already attempted.</summary>
        private int _retries;

        /// <summary>Counts the attempts started so far, to tell whether a newer attempt began during Subscribe.</summary>
        private int _generation;

        /// <summary>Whether the sink has been disposed.</summary>
        private bool _disposed;

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnNext(T value) => downstream.OnNext(value);

        /// <inheritdoc/>
        public void OnError(Exception error)
        {
            if (Volatile.Read(ref _disposed))
            {
                return;
            }

            if (_retries < maxRetries)
            {
                var delay = delaySelector(_retries);
                _retries++;

                if (delay == TimeSpan.Zero)
                {
                    SubscribeToSource();
                }
                else
                {
                    _retryTimer.Disposable = scheduler.Schedule(this, delay, static (_, self) =>
                    {
                        self.SubscribeToSource();
                        return EmptyDisposable.Instance;
                    });
                }
            }
            else
            {
                downstream.OnError(error);
            }
        }

        /// <inheritdoc/>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        public void OnCompleted() => downstream.OnCompleted();

        /// <inheritdoc/>
        public void Dispose()
        {
            Volatile.Write(ref _disposed, true);
            _retryTimer.Dispose();
            _subscription.Dispose();
        }

        /// <summary>Starts the retry process.</summary>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Run() => SubscribeToSource();

        /// <summary>Subscribes to the source sequence unless the sink has been disposed.</summary>
        internal void SubscribeToSource()
        {
            if (Volatile.Read(ref _disposed))
            {
                return;
            }

            var generation = Interlocked.Increment(ref _generation);
            var subscription = source.Subscribe(this);

            // A source that fails inside Subscribe resubscribes re-entrantly before this call returns.
            // That newer attempt owns the slot; storing this finished one would dispose it and stall the sequence.
            if (generation == Volatile.Read(ref _generation))
            {
                _subscription.Disposable = subscription;
            }
            else
            {
                subscription.Dispose();
            }
        }
    }
}
