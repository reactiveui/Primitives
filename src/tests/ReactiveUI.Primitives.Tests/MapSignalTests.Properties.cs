// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks fused transformations across the range, list and witness paths.</summary>
public sealed partial class MapSignalTests
{
    /// <summary>The largest sampled range length.</summary>
    private const int RangeLimit = 32;

    /// <summary>The maximum number of joined transforms.</summary>
    private const int ChainLimit = 5;

    /// <summary>The indexed projection step.</summary>
    private const int IndexedStep = 2;

    /// <summary>The optional projection step.</summary>
    private const int ChooseStep = 3;

    /// <summary>The type filter step.</summary>
    private const int TypeFilterStep = 4;

    /// <summary>Generates an offset and a chain of operators for a nonempty range.</summary>
    private static readonly Gen<(int Start, int Count, int[] Steps)> Chains =
        Gen.Select(Gen.Int[-RangeLimit, RangeLimit], Gen.Int[1, RangeLimit], Gen.Int[0, ChainLimit].Array[1, ChainLimit]);

    /// <summary>Random mixed transforms agree with LINQ even when the source cannot use direct emission.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FusedTransformsMatchLinqAcrossSourceAndSubscriptionShapes() =>
        await Assert.That(static () => Chains.Sample(static (start, count, steps) =>
        {
            List<int> values = [.. Enumerable.Range(start, count)];
            IObservable<int>[] sources = [Signal.Range(start, count), values.ToSignal(), Signal.Defer(() => values.ToSignal())];
            return Array.TrueForAll(sources, source => MatchesTransforms(source, values, steps));
        })).ThrowsNothing();

    /// <summary>Projection errors preserve the prefix and deliver exactly the original error.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ProjectionFailureKeepsOnlyThePrefixBeforeTheError() =>
        await Assert.That(static () => Gen.Select(Gen.Int[-RangeLimit, RangeLimit], Gen.Int[1, RangeLimit], Gen.Int[0, RangeLimit])
            .Sample(static (start, count, position) =>
            {
                var failedValue = start + (position % count);
                var error = new InvalidOperationException("Projection failed");
                List<int> values = [.. Enumerable.Range(start, count)];
                IObservable<int>[] sources = [Signal.Range(start, count), values.ToSignal(), Signal.Defer(() => values.ToSignal())];
                return Array.TrueForAll(sources, source =>
                {
                    var projected = source.Keep(static _ => true).Map(value => value == failedValue ? throw error : value);
                    var actual = RecordingWitness<int>.Run(projected);
                    return actual.Completed == 0 && actual.Errors.Count == 1 && actual.Errors[0] == error
                        && actual.Values.SequenceEqual(values.Take(position % count));
                });
            })).ThrowsNothing();

    /// <summary>Applies the same generated operations to the signal and the LINQ model.</summary>
    /// <param name="source">The observable source shape.</param>
    /// <param name="values">The values sent by the source.</param>
    /// <param name="steps">The transformation choices.</param>
    /// <returns>Whether the observer and callback paths both match the model.</returns>
    private static bool MatchesTransforms(IObservable<int> source, List<int> values, int[] steps)
    {
        IEnumerable<int> model = values;
        List<int> taps = [];
        List<int> expectedTaps = [];
        foreach (var step in steps)
        {
            switch (step)
            {
                case 0:
                {
                    source = source.Map(static value => value + 1);
                    model = model.Select(static value => value + 1);
                    break;
                }

                case 1:
                {
                    source = source.Keep(static value => value >= 0);
                    model = model.Where(static value => value >= 0);
                    break;
                }

                case IndexedStep:
                {
                    source = source.MapIndexed(static (value, index) => value - index);
                    model = model.Select(static (value, index) => value - index);
                    break;
                }

                case ChooseStep:
                {
                    source = source.Choose(static value => (value > 0, -value));
                    model = model.Where(static value => value > 0).Select(static value => -value);
                    break;
                }

                case TypeFilterStep:
                {
                    source = source.Map(static value => (object)value).KeepType<int>();
                    break;
                }

                default:
                {
                    source = source.Tap(taps.Add);
                    model = model.Select(value =>
                    {
                        expectedTaps.Add(value);
                        return value;
                    });
                    break;
                }
            }
        }

        var expectedValues = model.ToArray();
        var observerMatches = RecordingWitness<int>.Run(source).CompletedWith(expectedValues) && taps.SequenceEqual(expectedTaps);
        taps.Clear();
        RecordingWitness<int> callbacks = new();
        using var subscription = source.Subscribe(callbacks.OnNext, callbacks.OnError, callbacks.OnCompleted);
        return observerMatches && callbacks.CompletedWith(expectedValues) && taps.SequenceEqual(expectedTaps);
    }
}
