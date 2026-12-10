// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using System.Threading.Tasks.Sources;
using ReactiveUI.Primitives.Internal;

namespace ReactiveUI.Primitives.Async.Advanced;

/// <summary>Provides reusable cancellable delays driven by a supplied time provider.</summary>
/// <remarks>The first timer or cancellation callback determines the result.</remarks>
[System.Diagnostics.DebuggerDisplay("PooledDelaySource: Completed = {_completed}, Timer = {_timer}")]
public sealed class PooledDelaySource : IValueTaskSource
{
    /// <summary>State value for <see cref="_completed"/> meaning "no terminal event yet".</summary>
    private const int StateOpen = 0;

    /// <summary>State value for <see cref="_completed"/> meaning "the timer or a pre-cancelled token claimed completion".</summary>
    private const int StateClaimed = 1;

    /// <summary>State value for <see cref="_completed"/> meaning "cancellation claimed completion while a timer was running".</summary>
    private const int StateCancelled = 2;

    /// <summary>One reusable delay source per thread; concurrent rentals allocate when this slot is empty.</summary>
    [ThreadStatic]
    private static PooledDelaySource? _threadCached;

    /// <summary>The completion source, whose continuations run asynchronously.</summary>
    private ManualResetValueTaskSourceCore<bool> _core = new() { RunContinuationsAsynchronously = true };

    /// <summary>Tracks completion: <see cref="StateOpen"/> until the timer or cancellation claims it; then <see cref="StateClaimed"/> or <see cref="StateCancelled"/>.</summary>
    private int _completed;

    /// <summary>The active timer, or <see langword="null"/> when the source isn't currently in use.</summary>
    private ITimer? _timer;

    /// <summary>The cancellation registration, or <c>default</c> when not registered.</summary>
    private CancellationTokenRegistration _cancellationRegistration;

    /// <summary>Initializes a new instance of the <see cref="PooledDelaySource"/> class.</summary>
    private PooledDelaySource()
    {
    }

    /// <summary>Rents a source from the per-thread cache, allocating a new one only on cache miss.</summary>
    /// <returns>A reset, ready-to-use <see cref="PooledDelaySource"/>.</returns>
    public static PooledDelaySource Rent()
    {
        var cached = _threadCached;
        if (cached is null)
        {
            return new();
        }

        _threadCached = null;
        return cached;
    }

    /// <summary>Creates a cancellable delay using the supplied time provider.</summary>
    /// <param name="delay">The duration to delay.</param>
    /// <param name="timeProvider">The time provider to use for the delay.</param>
    /// <param name="cancellationToken">A token to cancel the delay.</param>
    /// <returns>A <see cref="ValueTask"/> that completes after the specified delay.</returns>
    public static ValueTask DelayAsync(
        TimeSpan delay,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        ArgumentExceptionHelper.ThrowIfNull(timeProvider);

        return timeProvider == TimeProvider.System
            ? DelayOnSystemClockAsync(delay, cancellationToken)
            : Rent().BeginAsync(delay, timeProvider, cancellationToken);
    }

    /// <summary>Begins a delay that completes when its timer or cancellation fires first.</summary>
    /// <param name="delay">The dueTime passed to <see cref="TimeProvider.CreateTimer"/>.</param>
    /// <param name="timeProvider">The non-System time provider supplying the timer.</param>
    /// <param name="cancellationToken">Cancellation token observed while waiting.</param>
    /// <returns>A <see cref="ValueTask"/> backed by this source.</returns>
    /// <remarks>Await the returned value exactly once; consuming its result returns this source to the pool.</remarks>
    public ValueTask BeginAsync(TimeSpan delay, TimeProvider timeProvider, CancellationToken cancellationToken)
    {
        if (cancellationToken.IsCancellationRequested)
        {
            _completed = StateClaimed;
            _core.SetException(new OperationCanceledException(cancellationToken));
            return new(this, _core.Version);
        }

        _timer = timeProvider.CreateTimer(
            static state => ((PooledDelaySource)state!).OnTimerFired(),
            this,
            delay,
            Timeout.InfiniteTimeSpan);

        if (Volatile.Read(ref _completed) == StateClaimed)
        {
            return new(this, _core.Version);
        }

        if (cancellationToken.CanBeCanceled)
        {
            _cancellationRegistration = cancellationToken.UnsafeRegister(
                static (state, ct) => ((PooledDelaySource)state!).OnCancelled(ct),
                this);
        }

        return new(this, _core.Version);
    }

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public ValueTaskSourceStatus GetStatus(short token) => _core.GetStatus(token);

    /// <inheritdoc/>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void OnCompleted(
        Action<object?> continuation,
        object? state,
        short token,
        ValueTaskSourceOnCompletedFlags flags) =>
        _core.OnCompleted(continuation, state, token, flags);

    /// <inheritdoc/>
    public void GetResult(short token)
    {
        try
        {
            _ = _core.GetResult(token);
        }
        finally
        {
            ReturnToPool();
        }
    }

    /// <summary>Waits for the system clock or cancellation.</summary>
    /// <param name="delay">The duration to wait.</param>
    /// <param name="cancellationToken">Cancellation for the wait.</param>
    /// <returns>The delay operation.</returns>
    private static ValueTask DelayOnSystemClockAsync(TimeSpan delay, CancellationToken cancellationToken) =>
        new(Task.Delay(delay, cancellationToken));

    /// <summary>Completes the delay successfully when the timer's dueTime elapses, unless cancellation claimed it first.</summary>
    private void OnTimerFired()
    {
        if (!ConcurrencyRaceHelpers.TryClaim(ref _completed, StateOpen, StateClaimed))
        {
            return;
        }

        _core.SetResult(true);
    }

    /// <summary>Faults the delay with <see cref="OperationCanceledException"/> when the caller's token fires, unless the timer claimed it first.</summary>
    /// <param name="cancellationToken">The cancellation token that fired.</param>
    private void OnCancelled(CancellationToken cancellationToken)
    {
        if (!ConcurrencyRaceHelpers.TryClaim(ref _completed, StateOpen, StateCancelled))
        {
            return;
        }

        _core.SetException(new OperationCanceledException(cancellationToken));
    }

    /// <summary>Resets per-call state and caches the instance in the per-thread slot.</summary>
    private void ReturnToPool()
    {
        // Disposing the registration waits for a running cancellation callback, but disposing a timer does not wait
        // for its callback. A cancelled delay's timer can still fire later, so that source is dropped, not reused:
        // its late callback must not complete the next delay.
        _cancellationRegistration.Dispose();
        _cancellationRegistration = default;
        _timer?.Dispose();
        _timer = null;
        if (_completed == StateCancelled)
        {
            return;
        }

        _completed = StateOpen;
        _core.Reset();
        _threadCached ??= this;
    }
}
