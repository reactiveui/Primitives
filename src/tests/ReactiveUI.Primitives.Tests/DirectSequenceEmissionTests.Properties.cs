// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Advanced;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks direct emission with non-integer source elements.</summary>
public sealed partial class DirectSequenceEmissionTests
{
    /// <summary>The largest array of strings to project or accumulate.</summary>
    private const int TextInputLimit = 20;

    /// <summary>Length projection and accumulation over indexable strings agree with LINQ.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task IndexableTextProjectionAndAccumulationMatchLinq() =>
        await Assert.That(static () => Gen.Select(Gen.String.Array[0, TextInputLimit], Gen.Int[0, TextInputLimit])
            .Sample(static (values, minimum) =>
            {
                var source = Signal.FromEnumerable(values);
                var lengths = values.Select(static value => value.Length);
                var projected = source.Map(static value => value.Length).Keep(length => length >= minimum);
                RecordingWitness<int> callbacks = new();
                using var subscription = projected.Subscribe(callbacks.OnNext, callbacks.OnError, callbacks.OnCompleted);

                var sum = source.Reduce(0, static (running, value) => running + value.Length);
                return callbacks.CompletedWith(lengths.Where(length => length >= minimum))
                    && RecordingWitness<int>.Run(sum).CompletedWith([lengths.Sum()]);
            })).ThrowsNothing();

    /// <summary>Core ranges and arrays stop on the same value and report the original callback exception.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task CoreCallbackFailurePreservesThePrefixAndException() =>
        await Assert.That(static () => Gen.Select(Gen.Int[1, TextInputLimit], Gen.Int[0, TextInputLimit])
            .Sample(static (count, index) =>
            {
                var faultAt = index % count;
                InvalidOperationException error = new("callback failed");
                var values = Enumerable.Range(0, count).ToArray();
                IObservable<int>[] sources = [Signal.Range(0, count), Signal.FromEnumerable(values)];
                foreach (var source in sources)
                {
                    IObservable<int>[] operators =
                    [
                        new MapSignal<int, int>(source, value => value == faultAt ? throw error : value),
                        new FusedKeepSignal<int>(source, value => value == faultAt ? throw error : true),
                        new TapWithSignal<int, int>(source, faultAt, (stop, value) =>
                        {
                            if (value == stop)
                            {
                                throw error;
                            }
                        }),
                    ];
                    if (!Array.TrueForAll(operators, observable =>
                    {
                        var trace = RecordingWitness<int>.Run(observable);
                        return trace.Values.SequenceEqual(values.Take(faultAt)) && trace.Completed == 0
                            && trace.Errors.Count == 1 && ReferenceEquals(trace.Errors[0], error);
                    }))
                    {
                        return false;
                    }
                }

                return true;
            })).ThrowsNothing();
}
