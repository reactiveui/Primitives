// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using CsCheck;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Compares throttling to a virtual timeline that starts a window only on emission.</summary>
public partial class ThrottleFirstObservableTests
{
    /// <summary>The longest generated stream.</summary>
    private const int InputLimit = 36;

    /// <summary>The largest time gap or window.</summary>
    private const int TimeLimit = 12;

    /// <summary>Suppressed values do not extend the window, and a value at the exact boundary passes through.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ThrottleFirstMatchesTheEmissionTimeline() =>
        await Assert.That(static () => Gen.Select(Gen.Int[0, TimeLimit].Array[0, InputLimit], Gen.Int[1, TimeLimit])
            .Sample(static (gaps, window) =>
            {
                using Subject<int> source = new();
                VirtualClock clock = new();
                List<int> actual = [];
                List<int> expected = [];
                var completed = 0;
                using var subscription = source.ThrottleFirst(TimeSpan.FromTicks(window), clock).Subscribe(actual.Add, () => completed++);
                var next = 0;
                var time = 0;
                for (var index = 0; index < gaps.Length; index++)
                {
                    time += gaps[index];
                    clock.AdvanceBy(TimeSpan.FromTicks(gaps[index]));
                    source.OnNext(index);
                    if (time < next)
                    {
                        continue;
                    }

                    expected.Add(index);
                    next = time + window;
                }

                source.OnCompleted();
                return completed == 1 && actual.SequenceEqual(expected);
            })).ThrowsNothing();
}
