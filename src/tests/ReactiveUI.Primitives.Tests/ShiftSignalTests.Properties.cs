// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks timed operators against independently calculated virtual timelines.</summary>
public class ShiftSignalTests
{
    /// <summary>The largest generated input length.</summary>
    private const int ScriptLimit = 24;

    /// <summary>The largest increment of virtual time.</summary>
    private const int TimeLimit = 12;

    /// <summary>Scaling prevents a source event and timer from sharing a timestamp.</summary>
    private const int TickScale = 2;

    /// <summary>Generates positive gaps between consecutive input values.</summary>
    private static readonly Gen<int[]> Gaps = Gen.Int[1, TimeLimit].Array[0, ScriptLimit];

    /// <summary>Delay shifts all values and successful completion by exactly the relative due time.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task DelayShiftsValuesAndCompletionByTheDueTime() =>
        await Assert.That(static () => Gen.Select(Gaps, Gen.Int[1, TimeLimit]).Sample(static (gaps, due) =>
        {
            VirtualClock clock = new();
            using Signal<int> source = new();
            List<(int Value, long Time)> received = [];
            long? completedAt = null;
            var origin = clock.Now;
            using var subscription = source.Delay(TimeSpan.FromTicks(due), clock)
                .Subscribe(value => received.Add((value, (clock.Now - origin).Ticks)), () => completedAt = (clock.Now - origin).Ticks);

            List<(int Value, long Time)> expected = [];
            long now = 0;
            foreach (var gap in gaps)
            {
                clock.AdvanceBy(TimeSpan.FromTicks(gap));
                now += gap;
                source.OnNext(gap);
                expected.Add((gap, now + due));
            }

            source.OnCompleted();
            clock.AdvanceBy(TimeSpan.FromTicks(due));
            return completedAt == now + due && received.SequenceEqual(expected);
        })).ThrowsNothing();

    /// <summary>Throttle emits only values surviving the quiet period and flushes a pending value on completion.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ThrottleMatchesTheQuietPeriodModel() =>
        await Assert.That(static () => Gen.Select(Gaps, Gen.Int[1, TimeLimit]).Sample(static (gaps, limit) =>
        {
            VirtualClock clock = new();
            using Signal<int> source = new();
            RecordingWitness<int> actual = new();
            var due = (limit * TickScale) + 1;
            using var subscription = source.Throttle(TimeSpan.FromTicks(due), clock).Subscribe(actual);
            List<int> expected = [];
            for (var index = 0; index < gaps.Length; index++)
            {
                clock.AdvanceBy(TimeSpan.FromTicks(gaps[index] * TickScale));
                source.OnNext(index);
                if (index == gaps.Length - 1 || gaps[index + 1] * TickScale > due)
                {
                    expected.Add(index);
                }
            }

            source.OnCompleted();
            clock.AdvanceBy(TimeSpan.FromTicks(due));
            return actual.CompletedWith(expected);
        })).ThrowsNothing();
}
