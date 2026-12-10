// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Reactive.Concurrency;

namespace ReactiveUI.Primitives.Reactive.Tests;

/// <summary>Tests the scheduling overloads the seam adds to a System.Reactive scheduler.</summary>
public partial class SequencerSchedulingExtensionsTests
{
    /// <summary>State threaded through the closure-free stateful overloads.</summary>
    private const int ScheduledState = 42;

    /// <summary>How many times the three action overloads run between them.</summary>
    private const int ExpectedActionRuns = 3;

    /// <summary>How many times the recursive overload reschedules itself before it stops.</summary>
    private const int ExpectedRecursiveRuns = 3;

    /// <summary>The latest due time, in ticks, a generated item uses.</summary>
    private const int MaxDelayTicks = 50;

    /// <summary>How many delayed overloads the property picks from: relative, absolute and relative with state.</summary>
    private const int DelayedOverloads = 3;

    /// <summary>The most items a generated schedule holds.</summary>
    private const int MaxScheduledItems = 8;

    // Fully qualified: an unqualified IScheduler makes the seam's overloads ambiguous with System.Reactive's own.
    /// <summary>The scheduler the seam forwards to, typed as the interface the seam extends.</summary>
    private static readonly System.Reactive.Concurrency.IScheduler InlineScheduler =
        System.Reactive.Concurrency.ImmediateScheduler.Instance;

    /// <summary>A due time in the past, so absolute scheduling runs inline.</summary>
    private static readonly DateTimeOffset ElapsedDueTime = DateTimeOffset.UnixEpoch;

    /// <summary>The state both stateful overloads must hand back, once each.</summary>
    private static readonly int[] ExpectedStatePair = [ScheduledState, ScheduledState];

    /// <summary>
    /// For any delays, work scheduled through each relative and absolute overload runs once, at its due time on a
    /// virtual clock, and not before.
    /// </summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task DelayedOverloadsRunEachItemOnceAtItsDueTimeForAnyDelays() =>
        await Assert.That(static () => Gen.Select(Gen.Int[0, MaxDelayTicks], Gen.Int[0, DelayedOverloads - 1]).Array[0, MaxScheduledItems]
            .Sample(static items =>
            {
                Microsoft.Reactive.Testing.TestScheduler clock = new();
                System.Reactive.Concurrency.IScheduler scheduler = clock;
                var ranAt = new long[items.Length];
                Array.Fill(ranAt, -1);
                for (var index = 0; index < items.Length; index++)
                {
                    var (delay, overload) = items[index];
                    var slot = index;
                    Action record = () => ranAt[slot] = clock.Clock;
                    _ = overload switch
                    {
                        0 => scheduler.Schedule(TimeSpan.FromTicks(delay), record),
                        1 => scheduler.Schedule(new DateTimeOffset(delay, TimeSpan.Zero), record),
                        _ => scheduler.Schedule(slot, TimeSpan.FromTicks(delay), at => ranAt[at] = clock.Clock),
                    };
                }

                clock.AdvanceTo(MaxDelayTicks - 1);
                var noneEarly = items.Select(static (item, index) => (item.Item1, index)).All(pair => pair.Item1 < MaxDelayTicks || ranAt[pair.index] == -1);
                clock.AdvanceTo(MaxDelayTicks);

                // TestScheduler runs work that is due now, or earlier, one tick after the current time.
                return noneEarly && items.Select(static (item, index) => (item.Item1, index)).All(pair => ranAt[pair.index] == Math.Max(pair.Item1, 1));
            })).ThrowsNothing();

    /// <summary>Verifies a work item scheduled through the seam is executed by the scheduler.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task ScheduleWorkItemExecutesIt()
    {
        CountingWorkItem item = new();

        InlineScheduler.Schedule(item);

        await Assert.That(item.ExecuteCount).IsEqualTo(1);
    }

    /// <summary>Verifies the seam rejects a missing work item rather than posting nothing.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task ScheduleWorkItemRejectsNull() =>
        await Assert.That(static () => InlineScheduler.Schedule((IWorkItem)null!))
            .ThrowsExactly<ArgumentNullException>();

    /// <summary>Verifies the immediate, relative, and absolute action overloads all run their action.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task ActionOverloadsRunOnTheScheduler()
    {
        RunCounter counter = new();

        using var immediate = InlineScheduler.Schedule(counter.Record);
        using var relative = InlineScheduler.Schedule(TimeSpan.Zero, counter.Record);
        using var absolute = InlineScheduler.Schedule(ElapsedDueTime, counter.Record);

        await Assert.That(counter.RunCount).IsEqualTo(ExpectedActionRuns);
    }

    /// <summary>Verifies the recursive overload keeps running until the action stops asking for another turn.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task RecursiveOverloadRunsUntilItStopsRescheduling()
    {
        var ran = 0;

        using var subscription = InlineScheduler.Schedule(self =>
        {
            ran++;
            if (ran >= ExpectedRecursiveRuns)
            {
                return;
            }

            self();
        });

        await Assert.That(ran).IsEqualTo(ExpectedRecursiveRuns);
    }

    /// <summary>Verifies the stateful overloads hand the caller's state back without a captured closure.</summary>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    public async Task StatefulOverloadsPassStateThrough()
    {
        List<int> received = [];

        using var immediate = InlineScheduler.Schedule(ScheduledState, received.Add);
        using var delayed = InlineScheduler.Schedule(ScheduledState, TimeSpan.Zero, received.Add);

        await Assert.That(received).IsEquivalentTo(ExpectedStatePair, EqualityComparer<int>.Default);
    }

    /// <summary>Work item that counts how often the scheduler executed it.</summary>
    private sealed class CountingWorkItem : IWorkItem
    {
        /// <summary>Gets the number of executions.</summary>
        public int ExecuteCount { get; private set; }

        /// <inheritdoc/>
        public void Execute() => ExecuteCount++;
    }

    /// <summary>Counts action invocations through a method-group callback.</summary>
    private sealed class RunCounter
    {
        /// <summary>Gets the number of times the scheduler ran the action.</summary>
        public int RunCount { get; private set; }

        /// <summary>Records one run of the scheduled action.</summary>
        public void Record() => RunCount++;
    }
}
