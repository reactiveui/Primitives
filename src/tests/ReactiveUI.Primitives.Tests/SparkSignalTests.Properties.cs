// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Core;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks notification materialization as a round trip.</summary>
public class SparkSignalTests
{
    /// <summary>The largest generated source.</summary>
    private const int SourceLimit = 40;

    /// <summary>Materialization emits one spark per value and exactly one for the terminal.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task MaterializeThenDematerializePreservesValuesAndTerminal() =>
        await Assert.That(static () => Gen.Select(Gen.Int.Array[0, SourceLimit], Gen.Bool).Sample(static (values, fail) =>
        {
            var error = new InvalidOperationException("Source failed");
            var source = fail ? values.ToSignal().Concat(Signal.Throw<int>(error)) : values.ToSignal();
            var materialized = source.Materialize();
            var expectedTerminal = fail ? Spark.CreateOnError<int>(error) : Spark.CreateOnCompleted<int>();
            var expected = values.Select(Spark.CreateOnNext).Append(expectedTerminal);
            var actual = RecordingWitness<int>.Run(materialized.Dematerialize());
            var terminalMatches = fail
                ? actual.Completed == 0 && actual.Errors.SequenceEqual([error])
                : actual.Completed == 1 && actual.Errors.Count == 0;

            return RecordingWitness<Spark<int>>.Run(materialized).CompletedWith(expected)
                && actual.Values.SequenceEqual(values)
                && terminalMatches;
        })).ThrowsNothing();
}
