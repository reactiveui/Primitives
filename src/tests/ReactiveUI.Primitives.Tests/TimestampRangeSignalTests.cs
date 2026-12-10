// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Tests the range fast path that timestamps each value of a <see cref="RangeSignal"/>.</summary>
public class TimestampRangeSignalTests
{
    /// <summary>The number of values in the test range.</summary>
    private const int RangeCount = 3;

    /// <summary>An int range is timestamped value by value.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task IntRangeValuesAreTimestamped()
    {
        List<int> values = [];
        TimestampRangeSignal<int> signal = new(new RangeSignal(1, RangeCount), Sequencer.Immediate);

        using var subscription = signal.Subscribe(moment => values.Add(moment.Value), static _ => { }, static () => { });

        await Assert.That(values.SequenceEqual(Enumerable.Range(1, RangeCount))).IsTrue();
    }

    /// <summary>A value type other than <see cref="int"/> is rejected, because the range values are read as that type in place.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task NonIntValueTypeIsRejected() =>
        await Assert.That(static () => new TimestampRangeSignal<long>(new RangeSignal(1, RangeCount), Sequencer.Immediate))
            .ThrowsExactly<NotSupportedException>();
}
