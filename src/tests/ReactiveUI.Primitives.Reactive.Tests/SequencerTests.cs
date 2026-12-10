// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Concurrency;
using CsCheck;
using ReactiveUI.Primitives.Reactive.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Primitives.Reactive.Tests;

/// <summary>Verifies <see cref="Sequencer"/> maps each built-in sequencer onto its System.Reactive scheduler and forwards interval normalization.</summary>
public class SequencerTests
{
    /// <summary>How many scheduling helpers the schedule property rotates through.</summary>
    private const int HelperCount = 4;

    /// <summary>The helper index that schedules at an absolute time.</summary>
    private const int AbsoluteHelper = 2;

    /// <summary>A negative interval, which normalization clamps to zero.</summary>
    private static readonly TimeSpan NegativeInterval = TimeSpan.FromSeconds(-5);

    /// <summary>A positive interval, which normalization leaves untouched.</summary>
    private static readonly TimeSpan PositiveInterval = TimeSpan.FromSeconds(5);

    /// <summary>Verifies the current-thread sequencer is System.Reactive's current-thread scheduler.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenCurrentThreadRead_ThenItIsTheCurrentThreadScheduler() =>
        await Assert.That(Sequencer.CurrentThread)
            .IsSameReferenceAs(System.Reactive.Concurrency.CurrentThreadScheduler.Instance);

    /// <summary>Verifies the immediate sequencer is System.Reactive's immediate scheduler.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenImmediateRead_ThenItIsTheImmediateScheduler() =>
        await Assert.That(Sequencer.Immediate)
            .IsSameReferenceAs(System.Reactive.Concurrency.ImmediateScheduler.Instance);

    /// <summary>Verifies the default sequencer is System.Reactive's task-pool scheduler.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenDefaultRead_ThenItIsTheTaskPoolScheduler() =>
        await Assert.That(Sequencer.Default)
            .IsSameReferenceAs(System.Reactive.Concurrency.TaskPoolScheduler.Default);

    /// <summary>Verifies a negative interval normalizes to zero.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenNegativeIntervalNormalized_ThenItBecomesZero() =>
        await Assert.That(Sequencer.Normalize(NegativeInterval)).IsEqualTo(TimeSpan.Zero);

    /// <summary>Verifies a positive interval survives normalization unchanged.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task WhenPositiveIntervalNormalized_ThenItIsUnchanged() =>
        await Assert.That(Sequencer.Normalize(PositiveInterval)).IsEqualTo(PositiveInterval);

    /// <summary>For any interval, normalization clamps negative intervals to zero and leaves the rest unchanged.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task NormalizeClampsOnlyNegativeIntervalsForAnyTicks() =>
        await Assert.That(static () => Gen.Long.Sample(static ticks =>
            Sequencer.Normalize(TimeSpan.FromTicks(ticks)) == TimeSpan.FromTicks(Math.Max(ticks, 0)))).ThrowsNothing();

    /// <summary>
    /// For any schedule of immediate, relative, absolute and stateful work with some of it cancelled, the scheduling
    /// helpers run each live item exactly once and never run a cancelled one.
    /// </summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task AnyScheduleRunsEachLiveItemOnce() =>
        await Assert.That(static () => SequencerScheduleCheck.Plans.Sample(static plan =>
        {
            HistoricalScheduler scheduler = new();
            return SequencerScheduleCheck.RunsEachLiveItemOnce(
                plan,
                (delay, action) => ScheduleThroughHelper(scheduler, delay, action),
                scheduler.Start);
        })).ThrowsNothing();

    /// <summary>Schedules an action through one of the scheduling helpers, chosen by the delay.</summary>
    /// <param name="scheduler">The scheduler.</param>
    /// <param name="delay">How far ahead the work is due; zero schedules it immediately.</param>
    /// <param name="action">The work.</param>
    /// <returns>A handle that cancels the work.</returns>
    private static IDisposable ScheduleThroughHelper(HistoricalScheduler scheduler, int delay, Action action) =>
        (delay % HelperCount) switch
        {
            0 => Sequencer.Schedule(scheduler, action),
            1 => Sequencer.Schedule(scheduler, TimeSpan.FromTicks(delay), action),
            AbsoluteHelper => Sequencer.Schedule(scheduler, scheduler.Now.AddTicks(delay), action),
            _ => Sequencer.Schedule(scheduler, action, TimeSpan.FromTicks(delay), static run => run()),
        };
}
