// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Core;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks the values and times attached to virtual clock notifications.</summary>
public partial class TimeIntervalTests
{
    /// <summary>The maximum number of generated clock steps.</summary>
    private const int StepLimit = 40;

    /// <summary>TimeInterval starts at zero and measures later gaps, while Timestamp records the exact time each value was sent.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task TimingOperatorsReportEveryVirtualClockStep() =>
        await Assert.That(static () => Gen.Int[0, StepLimit].Array[0, StepLimit].Sample(static gaps =>
        {
            VirtualClock clock = new();
            using Signal<int> source = new();
            var origin = clock.Now;
            RecordingWitness<TimeInterval<int>> intervals = new();
            RecordingWitness<Moment<int>> moments = new();
            using var intervalSubscription = source.TimeInterval(clock).Subscribe(intervals);
            using var timestampSubscription = source.Timestamp(clock).Subscribe(moments);
            List<Moment<int>> expectedMoments = [];
            long ticks = 0;
            foreach (var gap in gaps)
            {
                ticks += gap;
                clock.AdvanceBy(TimeSpan.FromTicks(gap));
                source.OnNext(gap);
                expectedMoments.Add(new(gap, origin.AddTicks(ticks)));
            }

            source.OnCompleted();
            var expectedIntervals = gaps.Select(static (gap, index) => new TimeInterval<int>(gap, TimeSpan.FromTicks(index == 0 ? 0 : gap)));
            return intervals.CompletedWith(expectedIntervals) && moments.CompletedWith(expectedMoments)
                && intervals.Values.Sum(static interval => interval.Interval.Ticks) == ticks - gaps.FirstOrDefault();
        })).ThrowsNothing();
}
