// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks for <see cref="VirtualClock"/> scheduling against a sorted-list model.</summary>
public partial class VirtualClockTests
{
    /// <summary>The number of distinct script operations.</summary>
    private const int ScriptOperationCount = 6;

    /// <summary>The most script operations in one run.</summary>
    private const int ScriptLengthMaximum = 60;

    /// <summary>The largest tick offset in a script operation.</summary>
    private const int OffsetMaximum = 10;

    /// <summary>The largest sleep in a script operation.</summary>
    private const int SleepMaximum = 5;

    /// <summary>The number of child delays, where the lowest means no child.</summary>
    private const int ChildChoices = 5;

    /// <summary>Selects scheduling after a relative delay.</summary>
    private const int ScheduleRelativeOperation = 0;

    /// <summary>Selects scheduling at an absolute time.</summary>
    private const int ScheduleAbsoluteOperation = 1;

    /// <summary>Selects cancelling a scheduled item.</summary>
    private const int CancelOperation = 2;

    /// <summary>Selects AdvanceBy.</summary>
    private const int AdvanceByOperation = 3;

    /// <summary>Selects AdvanceTo.</summary>
    private const int AdvanceToOperation = 4;

    /// <summary>Selects Sleep.</summary>
    private const int SleepOperation = 5;

    /// <summary>The number of stop modes: run on, change to infinite, dispose.</summary>
    private const int StopModeCount = 3;

    /// <summary>The longest virtual time the timer checks advance.</summary>
    private const int TimerHorizonMaximum = 60;

    /// <summary>The longest timer delay or period generated.</summary>
    private const int TimerDelayMaximum = 12;

    /// <summary>Generates scripts of scheduling, cancelling and advancing steps.</summary>
    private static readonly Gen<List<(int Operation, int First, int Second)>> Scripts =
        Gen.Select(Gen.Int[0, ScriptOperationCount - 1], Gen.Int[0, ScriptLengthMaximum], Gen.Int[0, ScriptLengthMaximum]).List[0, ScriptLengthMaximum];

    /// <summary>Random schedule, cancel, sleep and advance scripts run exactly the live due items once each, in due-time then scheduling order, with the clock never moving backward.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task AdvanceTo_WhenRunningRandomScripts_ThenMatchesTheSortedListModel() =>
        await Assert.That(static () => Scripts.Sample(static script =>
        {
            VirtualClock clock = new();
            ScriptModel model = new();
            List<(int Id, long Clock)> ran = [];
            List<IDisposable> handles = [];
            var previousClock = clock.Clock.Ticks;
            var ok = true;

            foreach (var (operation, first, second) in script)
            {
                ApplyStep(clock, model, ran, handles, operation, first, second);
                ok &= clock.Clock.Ticks >= previousClock
                    && clock.Clock.Ticks == model.Clock
                    && ran.SequenceEqual(model.Ran);
                previousClock = clock.Clock.Ticks;
            }

            return ok;
        })).ThrowsNothing();

    /// <summary>Moving the clock to an earlier time is refused, and a negative relative amount moves nothing.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task AdvanceTo_WhenMovingBackward_ThenThrowsAndLeavesTheClockAlone() =>
        await Assert.That(static () => Gen.Select(Gen.Long[1, long.MaxValue / ScriptLengthMaximum / ScriptLengthMaximum], Gen.Long[1, OffsetMaximum]).Sample(static (start, back) =>
        {
            VirtualClock clock = new();
            clock.AdvanceBy(TimeSpan.FromTicks(start));
            var before = clock.Clock;

            var refused = Assert.Throws<ArgumentOutOfRangeException>(() => clock.AdvanceTo(before - TimeSpan.FromTicks(back))) is not null;

            // Relative amounts are normalized, so a negative one is treated as zero.
            clock.AdvanceBy(TimeSpan.FromTicks(-back));
            clock.Sleep(TimeSpan.FromTicks(-back));

            return refused && clock.Clock == before;
        })).ThrowsNothing();

    /// <summary>Advancing from inside a running action throws the already-running error, and an advance of zero is a no-op.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task AdvanceBy_WhenCalledFromARunningAction_ThenThrowsInvalidOperation() =>
        await Assert.That(static () => Gen.Long[1, OffsetMaximum].Sample(static step =>
        {
            VirtualClock clock = new();
            Exception? reentrant = null;
            var noOpRan = false;
            _ = clock.Schedule(0, TimeSpan.FromTicks(step), (_, _) =>
            {
                reentrant = Assert.Throws<InvalidOperationException>(() => clock.AdvanceBy(TimeSpan.FromTicks(1)));
                clock.AdvanceBy(TimeSpan.Zero);
                noOpRan = true;
                return EmptyDisposable.Instance;
            });
            clock.AdvanceBy(TimeSpan.FromTicks(step));

            return reentrant is InvalidOperationException && noOpRan && clock.Clock.Ticks == step;
        })).ThrowsNothing();

    /// <summary>A timer fires the number of times its schedule predicts by any virtual time, and never after it is stopped or disposed.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task CreateTimer_WhenTheClockAdvances_ThenFiresAsOftenAsTheScheduleImplies() =>
        await Assert.That(static () => Gen.Select(
            Gen.Int[0, TimerDelayMaximum],
            Gen.Int[0, TimerDelayMaximum],
            Gen.Int[1, TimerHorizonMaximum],
            Gen.Int[0, StopModeCount - 1]).Sample(static (due, period, horizon, stopMode) =>
        {
            VirtualClock clock = new();
            var counter = new int[1];
            var timer = clock.CreateTimer(static state => ((int[])state!)[0]++, counter, TimeSpan.FromTicks(due), TimeSpan.FromTicks(period));
            clock.AdvanceBy(TimeSpan.FromTicks(horizon));
            var expected = 0;
            if (horizon >= due)
            {
                expected = period > 0 ? ((horizon - due) / period) + 1 : 1;
            }

            var ok = counter[0] == expected;

            if (stopMode == 1)
            {
                _ = timer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            }
            else
            {
                timer.Dispose();
            }

            clock.AdvanceBy(TimeSpan.FromTicks(horizon));
            timer.Dispose();
            return ok && counter[0] == expected;
        })).ThrowsNothing();

    /// <summary>The time provider and stopwatch views follow every advance.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task StartStopwatch_WhenTheClockAdvances_ThenElapsedAndTimestampTrackTheTotal() =>
        await Assert.That(static () => Gen.Long[0, OffsetMaximum].List[0, ScriptLengthMaximum].Sample(static steps =>
        {
            VirtualClock clock = new();
            clock.AdvanceBy(TimeSpan.FromTicks(OffsetMaximum));
            var start = clock.GetUtcNow();
            var startTimestamp = clock.GetTimestamp();
            var stopwatch = clock.StartStopwatch();
            long total = 0;
            var ok = stopwatch.Elapsed == TimeSpan.Zero;

            foreach (var step in steps)
            {
                clock.AdvanceBy(TimeSpan.FromTicks(step));
                total += step;
                ok &= stopwatch.Elapsed.Ticks == total
                    && clock.GetUtcNow() == start.AddTicks(total)
                    && clock.GetTimestamp() == startTimestamp + total;
            }

            return ok;
        })).ThrowsNothing();

    /// <summary>Applies one script step to the clock and to the model.</summary>
    /// <param name="clock">The clock.</param>
    /// <param name="model">The model.</param>
    /// <param name="ran">Receives the runs.</param>
    /// <param name="handles">The cancel handles of the scheduled items.</param>
    /// <param name="operation">The operation selector.</param>
    /// <param name="first">The first operation argument.</param>
    /// <param name="second">The second operation argument.</param>
    private static void ApplyStep(
        VirtualClock clock,
        ScriptModel model,
        List<(int Id, long Clock)> ran,
        List<IDisposable> handles,
        int operation,
        int first,
        int second)
    {
        var offset = first % (OffsetMaximum + 1);
        var childDelay = (second % ChildChoices) - 1;
        switch (operation)
        {
            case ScheduleRelativeOperation:
            {
                model.Add(offset, childDelay);
                handles.Add(ScheduleRelativeRecording(clock, ran, handles.Count, offset, childDelay));
                break;
            }

            case ScheduleAbsoluteOperation:
            {
                model.Add(offset, childDelay);
                handles.Add(ScheduleAbsoluteRecording(clock, ran, handles.Count, offset, childDelay));
                break;
            }

            case CancelOperation when handles.Count > 0:
            {
                model.Cancel(first % handles.Count);
                handles[first % handles.Count].Dispose();
                break;
            }

            case AdvanceByOperation:
            {
                model.AdvanceTo(model.Clock + offset);
                clock.AdvanceBy(TimeSpan.FromTicks(offset));
                break;
            }

            case AdvanceToOperation:
            {
                model.AdvanceTo(model.Clock + offset);
                clock.AdvanceTo(clock.Clock + TimeSpan.FromTicks(offset));
                break;
            }

            case SleepOperation:
            {
                var sleep = first % (SleepMaximum + 1);
                model.Sleep(sleep);
                clock.Sleep(TimeSpan.FromTicks(sleep));
                break;
            }
        }
    }

    /// <summary>Schedules a recording action after a relative delay, optionally scheduling a child from inside it.</summary>
    /// <param name="clock">The clock.</param>
    /// <param name="ran">Receives the identity and clock reading of each run.</param>
    /// <param name="id">The identity of the item.</param>
    /// <param name="delay">The delay in ticks.</param>
    /// <param name="childDelay">The child delay in ticks, or a negative value for no child.</param>
    /// <returns>The handle that cancels the item.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static IDisposable ScheduleRelativeRecording(VirtualClock clock, List<(int Id, long Clock)> ran, int id, int delay, int childDelay) =>
        clock.Schedule(id, TimeSpan.FromTicks(delay), (_, state) => Record(clock, ran, state, childDelay));

    /// <summary>Schedules a recording action at an absolute time, optionally scheduling a child from inside it.</summary>
    /// <param name="clock">The clock.</param>
    /// <param name="ran">Receives the identity and clock reading of each run.</param>
    /// <param name="id">The identity of the item.</param>
    /// <param name="delay">The offset from the current clock in ticks.</param>
    /// <param name="childDelay">The child delay in ticks, or a negative value for no child.</param>
    /// <returns>The handle that cancels the item.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static IDisposable ScheduleAbsoluteRecording(VirtualClock clock, List<(int Id, long Clock)> ran, int id, int delay, int childDelay) =>
        clock.ScheduleAbsolute(id, clock.Clock + TimeSpan.FromTicks(delay), (_, state) => Record(clock, ran, state, childDelay));

    /// <summary>Records one run and schedules the optional child.</summary>
    /// <param name="clock">The clock.</param>
    /// <param name="ran">Receives the run.</param>
    /// <param name="id">The identity of the running item.</param>
    /// <param name="childDelay">The child delay in ticks, or a negative value for no child.</param>
    /// <returns>An empty disposable.</returns>
    private static EmptyDisposable Record(VirtualClock clock, List<(int Id, long Clock)> ran, int id, int childDelay)
    {
        ran.Add((id, clock.Clock.Ticks));
        if (childDelay >= 0)
        {
            _ = clock.Schedule(-id - 1, TimeSpan.FromTicks(childDelay), (_, child) =>
            {
                ran.Add((child, clock.Clock.Ticks));
                return EmptyDisposable.Instance;
            });
        }

        return EmptyDisposable.Instance;
    }

    /// <summary>A sorted-list model of the virtual clock, counting time in ticks from the default clock value.</summary>
    private sealed class ScriptModel
    {
        /// <summary>The items that have been scheduled.</summary>
        private readonly List<ModelItem> _items = [];

        /// <summary>The next scheduling sequence number.</summary>
        private int _sequence;

        /// <summary>Gets the clock in ticks.</summary>
        public long Clock { get; private set; }

        /// <summary>Gets the runs the model expects so far.</summary>
        public List<(int Id, long Clock)> Ran { get; } = [];

        /// <summary>Adds an item due after a delay.</summary>
        /// <param name="delay">The delay in ticks.</param>
        /// <param name="childDelay">The child delay, or a negative value for none.</param>
        public void Add(int delay, int childDelay)
        {
            var id = _items.Count(static item => item.Id >= 0);
            _items.Add(new(id, Clock + delay, NextSequence(), childDelay));
        }

        /// <summary>Cancels an item that has not run.</summary>
        /// <param name="id">The identity of the item.</param>
        public void Cancel(int id)
        {
            var item = _items.First(candidate => candidate.Id == id);
            item.Cancelled = true;
        }

        /// <summary>Moves the clock without running anything.</summary>
        /// <param name="ticks">The amount to move.</param>
        public void Sleep(int ticks) => Clock += ticks;

        /// <summary>Runs every live item due at or before the target, then sets the clock to it.</summary>
        /// <param name="target">The target clock in ticks.</param>
        public void AdvanceTo(long target)
        {
            if (target == Clock)
            {
                return;
            }

            while (true)
            {
                var next = _items.Where(static item => !item.Cancelled && !item.Ran).OrderBy(static item => item.Due).ThenBy(static item => item.Sequence).FirstOrDefault();
                if (next is null || next.Due > target)
                {
                    break;
                }

                Clock = Math.Max(Clock, next.Due);
                next.Ran = true;
                Ran.Add((next.Id, Clock));
                if (next.ChildDelay >= 0)
                {
                    _items.Add(new(-next.Id - 1, Clock + next.ChildDelay, NextSequence(), -1));
                }
            }

            Clock = target;
        }

        /// <summary>Takes the next scheduling sequence number.</summary>
        /// <returns>The sequence number.</returns>
        private int NextSequence()
        {
            var sequence = _sequence;
            _sequence++;
            return sequence;
        }
    }

    /// <summary>One item scheduled in the model.</summary>
    /// <param name="id">The identity, negative for children.</param>
    /// <param name="due">The due time in ticks since the epoch.</param>
    /// <param name="sequence">The scheduling sequence number.</param>
    /// <param name="childDelay">The delay of the child the item schedules, or a negative value for none.</param>
    private sealed class ModelItem(int id, long due, int sequence, int childDelay)
    {
        /// <summary>Gets the identity, negative for children.</summary>
        public int Id { get; } = id;

        /// <summary>Gets the due time in ticks since the epoch.</summary>
        public long Due { get; } = due;

        /// <summary>Gets the scheduling sequence number.</summary>
        public int Sequence { get; } = sequence;

        /// <summary>Gets the delay of the child the item schedules, or a negative value for none.</summary>
        public int ChildDelay { get; } = childDelay;

        /// <summary>Gets or sets a value indicating whether the item was cancelled.</summary>
        public bool Cancelled { get; set; }

        /// <summary>Gets or sets a value indicating whether the item has run.</summary>
        public bool Ran { get; set; }
    }
}
