// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Async.Disposables;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks timer registration and delivery using the manual time provider.</summary>
public partial class FactorySignalTests
{
    /// <summary>The largest due time or period in ticks.</summary>
    private const int PropertyTimeLimit = 50;

    /// <summary>The largest number of ticks to request.</summary>
    private const int PropertyTickLimit = 12;

    /// <summary>Bounds waiting for timer registration and release if the pipeline fails.</summary>
    private static readonly TimeSpan PropertyTimeout = TimeSpan.FromSeconds(5);

    /// <summary>The first timer waits for the due time, subsequent timers wait for the period, and the final value detaches.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    public Task PeriodicTimerKeepsDueTimePeriodAndCount() =>
        Gen.Select(Gen.Int[1, PropertyTimeLimit], Gen.Int[1, PropertyTimeLimit], Gen.Int[1, PropertyTickLimit])
            .SampleAsync(static async (due, period, count) =>
            {
                ManualTimeProvider time = new();
                using CancellationTokenSource timeout = new(PropertyTimeout);
                TaskCompletionSource released = new(TaskCreationOptions.RunContinuationsAsynchronously);
                var timerSignal = SignalAsync.Timer(TimeSpan.FromTicks(due), TimeSpan.FromTicks(period), time);
                var trackedSignal = SignalAsync.Create<long>(async (observer, token) =>
                {
                    var subscription = await timerSignal.SubscribeAsync(observer, token);
                    return DisposableAsync.Create(
                        (Subscription: subscription, Released: released),
                        static async state =>
                        {
                            await state.Subscription.DisposeAsync();
                            state.Released.SetResult();
                        });
                });
                var pending = trackedSignal.Take(count).ToListAsync(timeout.Token).AsTask();
                for (var index = 0; index < count; index++)
                {
                    var timer = await time.NextTimerAsync(timeout.Token);
                    await Assert.That(pending.IsCompleted).IsFalse();
                    await Assert.That(timer.DueTime.Ticks).IsEqualTo(index == 0 ? due : period);
                    timer.Fire();
                }

                await Assert.That((await pending).SequenceEqual(Enumerable.Range(0, count).Select(static value => (long)value))).IsTrue();

                // The terminal result can arrive before the timer subscription finishes releasing.
                await released.Task.WaitAsync(timeout.Token);
            });
}
