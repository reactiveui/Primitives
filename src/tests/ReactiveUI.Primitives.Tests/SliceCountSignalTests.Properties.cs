// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Signals;
using Rx = System.Reactive.Linq.Observable;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks count-based windowing against Rx.</summary>
public partial class SliceCountSignalTests
{
    /// <summary>The longest generated stream.</summary>
    private const int InputLimit = 48;

    /// <summary>The largest generated window size or stride.</summary>
    private const int WindowLimit = 12;

    /// <summary>Window boundaries and notifications agree with Rx for random sizes, strides and terminals.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task WindowMatchesRxAcrossCountsSkipsAndTerminals() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, InputLimit], Gen.Int[1, WindowLimit], Gen.Int[1, WindowLimit], Gen.Bool)
            .Sample(static (values, count, skip, fail) =>
            {
                var error = new InvalidOperationException("Input failed");
                var source = values.ToSignal();
                var input = fail ? source.Concat(Signal.Throw<int>(error)) : source;
                var actual = RecordWindows(input.Window(count, skip));
                var expected = RecordWindows(Rx.Window(input, count, skip));

                return actual.Completed == expected.Completed && actual.Errors.SequenceEqual(expected.Errors)
                    && actual.Values.Count == expected.Values.Count
                    && actual.Values.Zip(expected.Values).All(static pair =>
                        pair.First.Completed == pair.Second.Completed
                        && pair.First.Errors.SequenceEqual(pair.Second.Errors)
                        && pair.First.Values.SequenceEqual(pair.Second.Values));
            })).ThrowsNothing();

    /// <summary>Attaches to each window as it opens, before the source can send its first value.</summary>
    /// <param name="windows">The outer sequence of windows.</param>
    /// <returns>The outer notifications and the notifications inside each window.</returns>
    private static RecordingWitness<RecordingWitness<int>> RecordWindows(IObservable<IObservable<int>> windows)
    {
        RecordingWitness<RecordingWitness<int>> result = new();
        List<IDisposable> subscriptions = [];
        try
        {
            using var outer = windows.Subscribe(
                window =>
                {
                    RecordingWitness<int> recording = new();
                    subscriptions.Add(window.Subscribe(recording));
                    result.OnNext(recording);
                },
                result.OnError,
                result.OnCompleted);
            return result;
        }
        finally
        {
            foreach (var subscription in subscriptions)
            {
                subscription.Dispose();
            }
        }
    }
}
