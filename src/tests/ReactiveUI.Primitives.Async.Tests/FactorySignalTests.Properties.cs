// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks timer registration and delivery using the manual time provider.</summary>
public partial class FactorySignalTests
{
    /// <summary>The largest due time or period in ticks.</summary>
    private const int PropertyTimeLimit = 50;

    /// <summary>The largest number of ticks to request.</summary>
    private const int PropertyTickLimit = 12;

    /// <summary>The first timer waits for the due time, subsequent timers wait for the period, and the final value detaches.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task PeriodicTimerKeepsDueTimePeriodAndCount() =>
        Gen.Select(Gen.Int[1, PropertyTimeLimit], Gen.Int[1, PropertyTimeLimit], Gen.Int[1, PropertyTickLimit])
            .SampleAsync(static async (due, period, count) =>
            {
                ManualTimeProvider time = new();
                var pending = SignalAsync.Timer(TimeSpan.FromTicks(due), TimeSpan.FromTicks(period), time)
                    .Take(count).ToListAsync(CancellationToken.None).AsTask();
                for (var index = 0; index < count; index++)
                {
                    var timer = await time.NextTimerAsync();
                    await Assert.That(pending.IsCompleted).IsFalse();
                    await Assert.That(timer.DueTime.Ticks).IsEqualTo(index == 0 ? due : period);
                    timer.Fire();
                }

                await Assert.That((await pending).SequenceEqual(Enumerable.Range(0, count).Select(static value => (long)value))).IsTrue();
                await Assert.That(time.PendingTimerCount).IsEqualTo(0);
            });
}
