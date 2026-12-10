// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Async.Tests.Internals;

/// <summary>Tests for <see cref = "PooledDelaySource"/>, the pooled <c>IValueTaskSource</c> backing <c>DelayAsync</c> on non-System <see cref = "TimeProvider"/> implementations.</summary>
public class PooledDelaySourceTests
{
    /// <summary>The delay used by the happy-path test.</summary>
    private static readonly TimeSpan ShortDelay = TimeSpan.FromMilliseconds(20);

    /// <summary>A delay long enough that it can only end through cancellation.</summary>
    private static readonly TimeSpan DelayOutlivingTheTest = TimeSpan.FromSeconds(10);

    /// <summary>Verifies that a pre-cancelled token fails the source immediately with <see cref = "OperationCanceledException"/> - the BeginAsync early-return path.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenPreCancelledToken_ThenFailsWithOperationCanceled()
    {
        using CancellationTokenSource cts = new();
        await cts.CancelAsync();
        var source = PooledDelaySource.Rent();
        var task = source.BeginAsync(ShortDelay, new ManualTimeProvider(), cts.Token);
        var ex = await Assert.That(async () => await task).ThrowsExactly<OperationCanceledException>();
        await Assert.That(ex).IsNotNull();
    }

    /// <summary>Verifies that the timer fires on a normal token and the source completes successfully.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenTimerFires_ThenSourceCompletes()
    {
        var source = PooledDelaySource.Rent();
        ManualTimeProvider time = new();
        var pending = source.BeginAsync(ShortDelay, time, CancellationToken.None);
        var timer = await time.NextTimerAsync();
        await Assert.That(pending.IsCompleted).IsFalse();
        await Assert.That(timer.DueTime).IsEqualTo(ShortDelay);
        timer.Fire();
        await pending;
    }

    /// <summary>A callback fired during timer creation completes before cancellation registration.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WhenTimerFiresDuringCreation_ThenCompletesSynchronously()
    {
        using CancellationTokenSource cancellation = new();
        var source = PooledDelaySource.Rent();
        var pending = source.BeginAsync(ShortDelay, new ImmediateTimeProvider(), cancellation.Token);
        await Assert.That(pending.IsCompletedSuccessfully).IsTrue();
        await cancellation.CancelAsync();
        await pending;
    }

    /// <summary>Verifies that a token cancelled mid-flight propagates an <see cref = "OperationCanceledException"/>.</summary>
    /// <returns>A <see cref = "Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenTokenCancelledMidFlight_ThenFailsWithOperationCanceled()
    {
        using CancellationTokenSource cts = new();
        var source = PooledDelaySource.Rent();
        var task = source.BeginAsync(DelayOutlivingTheTest, new ManualTimeProvider(), cts.Token);
        await cts.CancelAsync();
        var ex = await Assert.That(async () => await task).ThrowsExactly<OperationCanceledException>();
        await Assert.That(ex).IsNotNull();
    }

    /// <summary>The first terminal event owns the result even when the second event runs before consumption.</summary>
    /// <param name="cancelFirst">Whether cancellation precedes the timer callback.</param>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WhenTimerAndCancellationBothFire_ThenFirstEventWins(bool cancelFirst)
    {
        ManualTimeProvider time = new();
        using CancellationTokenSource cancellation = new();
        var source = PooledDelaySource.Rent();
        var pending = source.BeginAsync(ShortDelay, time, cancellation.Token);
        var timer = await time.NextTimerAsync();
        if (cancelFirst)
        {
            await cancellation.CancelAsync();
            timer.Fire();
            await Assert.That(async () => await pending).ThrowsExactly<OperationCanceledException>();
        }
        else
        {
            timer.Fire();
            await cancellation.CancelAsync();
            await pending;
        }
    }

    /// <summary>
    /// A timer from a cancelled delay that still fires after it was disposed, as <see cref="Timer"/> callbacks may, does
    /// not complete the next delay that reuses the pooled source.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WhenAStaleTimerFiresAfterCancellation_ThenTheNextDelayIsUnaffected()
    {
        LateFiringTimeProvider time = new();
        using CancellationTokenSource cancellation = new();
        var cancelled = PooledDelaySource.Rent().BeginAsync(DelayOutlivingTheTest, time, cancellation.Token);

        // CancelAsync finishes running the callback before its task completes. From there nothing awaits until the next
        // rental: AsTask consumes the result on this thread, returning the source to this thread's cache.
        await cancellation.CancelAsync();
        var consumed = cancelled.AsTask();
        var pending = PooledDelaySource.Rent().BeginAsync(DelayOutlivingTheTest, time, CancellationToken.None);
        time.Fire(0);
        var completedByStaleTimer = pending.IsCompleted;

        await Assert.That(consumed.IsCanceled).IsTrue();
        await Assert.That(completedByStaleTimer).IsFalse();

        time.Fire(1);
        await pending;
    }

    /// <summary>A provider whose timers fire on request even after disposal, like a callback already in flight.</summary>
    private sealed class LateFiringTimeProvider : TimeProvider
    {
        /// <summary>Every callback created, with its state, in creation order.</summary>
        private readonly List<(TimerCallback Callback, object? State)> _timers = [];

        /// <inheritdoc/>
        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            _timers.Add((callback, state));
            return new ManualTimeProvider.ManualTimer(callback, state, dueTime);
        }

        /// <summary>Runs the callback of the timer created at <paramref name="index"/>, ignoring disposal.</summary>
        /// <param name="index">The creation order of the timer.</param>
        [MethodImpl(MethodImplOptions.AggressiveInlining)]
        internal void Fire(int index) => _timers[index].Callback(_timers[index].State);
    }
}
