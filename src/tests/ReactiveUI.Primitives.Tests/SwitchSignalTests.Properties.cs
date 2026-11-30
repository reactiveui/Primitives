// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using CsCheck;
using ReactiveUI.Primitives.Signals;
using Rx = System.Reactive.Linq.Observable;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks downstream delivery as inner sources overlap and terminate.</summary>
public class SwitchSignalTests
{
    /// <summary>The maximum number of events in a script.</summary>
    private const int ScriptLimit = 28;

    /// <summary>The number of hot inner sources through which the script cycles.</summary>
    private const int InnerCount = 3;

    /// <summary>Signals the end of the current inner source.</summary>
    private const int CompleteCommand = 2;

    /// <summary>Switch, merge and concat match Rx even when an inner sends before or after its subscription.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FlatteningMatchesRxForHotInnerSources() =>
        await Assert.That(static () => Gen.Select(Gen.Int[0, CompleteCommand], Gen.Int[0, InnerCount - 1], Gen.Int)
            .Array[1, ScriptLimit].Sample(static script =>
                Matches(script, static source => source.Switch(), Rx.Switch)
                && Matches(script, static source => source.Merge(), Rx.Merge)
                && Matches(script, static source => source.Concat(), Rx.Concat))).ThrowsNothing();

    /// <summary>Replays identical events into the real operator and the reference.</summary>
    /// <param name="script">Commands that introduce, advance or complete inner signals.</param>
    /// <param name="actualOperator">The Primitives flattening operator under test.</param>
    /// <param name="rxOperator">The corresponding Rx operator.</param>
    /// <returns>Whether both notification traces match.</returns>
    private static bool Matches(
        (int Command, int Inner, int Value)[] script,
        Func<IObservable<IObservable<int>>, IObservable<int>> actualOperator,
        Func<IObservable<IObservable<int>>, IObservable<int>> rxOperator)
    {
        using Signal<IObservable<int>> outer = new();
        using Subject<IObservable<int>> rxOuter = new();
        var sources = Array.ConvertAll(new int[InnerCount], static _ => new Signal<int>());
        var rxSources = Array.ConvertAll(new int[InnerCount], static _ => new Subject<int>());
        RecordingWitness<int> actual = new();
        RecordingWitness<int> expected = new();
        using var subscription = actualOperator(outer).Subscribe(actual);
        using var rxSubscription = rxOperator(rxOuter).Subscribe(expected);
        try
        {
            foreach (var (command, inner, value) in script)
            {
                switch (command)
                {
                    case 0:
                    {
                        outer.OnNext(sources[inner]);
                        rxOuter.OnNext(rxSources[inner]);
                        break;
                    }

                    case 1:
                    {
                        sources[inner].OnNext(value);
                        rxSources[inner].OnNext(value);
                        break;
                    }

                    default:
                    {
                        sources[inner].OnCompleted();
                        rxSources[inner].OnCompleted();
                        break;
                    }
                }
            }

            outer.OnCompleted();
            rxOuter.OnCompleted();
            foreach (var (source, rxSource) in sources.Zip(rxSources))
            {
                source.OnCompleted();
                rxSource.OnCompleted();
            }

            return expected.Completed == 1 && expected.Errors.Count == 0 && actual.CompletedWith(expected.Values);
        }
        finally
        {
            foreach (var (source, rxSource) in sources.Zip(rxSources))
            {
                source.Dispose();
                rxSource.Dispose();
            }
        }
    }
}
