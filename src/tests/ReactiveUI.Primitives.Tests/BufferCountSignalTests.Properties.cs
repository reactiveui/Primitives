// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Signals;
using Rx = System.Reactive.Linq.Observable;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks count-limited buffering against chunking and Rx.</summary>
public class BufferCountSignalTests
{
    /// <summary>The longest generated stream.</summary>
    private const int InputLimit = 48;

    /// <summary>The largest generated buffer size or stride.</summary>
    private const int WindowLimit = 12;

    /// <summary>Overlapping, adjacent and gapped buffers agree with the reference on both terminal paths.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task BufferMatchesRxAcrossCountsSkipsAndTerminals() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, InputLimit], Gen.Int[1, WindowLimit], Gen.Int[1, WindowLimit], Gen.Bool)
            .Sample(static (values, count, skip, fail) =>
            {
                var error = new InvalidOperationException("Input failed");
                var source = values.ToSignal();
                var input = fail ? source.Concat(Signal.Throw<int>(error)) : source;
                var actual = RecordingWitness<IList<int>>.Run(input.Buffer(count, skip));
                var expected = RecordingWitness<IList<int>>.Run(Rx.Buffer(input, count, skip));

                return actual.Completed == expected.Completed && actual.Errors.SequenceEqual(expected.Errors)
                    && actual.Values.Count == expected.Values.Count
                    && actual.Values.Zip(expected.Values).All(static pair => pair.First.SequenceEqual(pair.Second))
                    && (fail || MatchesChunks(source, values, count));
            })).ThrowsNothing();

    /// <summary>Checks the tumbling buffer against independent array chunks.</summary>
    /// <param name="source">The signal under test.</param>
    /// <param name="values">The input values.</param>
    /// <param name="count">The chunk size.</param>
    /// <returns>Whether every chunk agrees and the buffer completes once.</returns>
    private static bool MatchesChunks(IObservable<int> source, int[] values, int count)
    {
        var actual = RecordingWitness<IList<int>>.Run(source.Buffer(count));
        var expected = values.Chunk(count).ToArray();
        return actual.Completed == 1 && actual.Errors.Count == 0 && actual.Values.Count == expected.Length
            && actual.Values.Zip(expected).All(static pair => pair.First.SequenceEqual(pair.Second));
    }
}
