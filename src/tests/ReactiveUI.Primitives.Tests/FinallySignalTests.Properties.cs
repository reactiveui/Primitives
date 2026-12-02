// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks finally actions when an observed signal terminates or is detached.</summary>
public class FinallySignalTests
{
    /// <summary>The largest generated source.</summary>
    private const int SourceLimit = 32;

    /// <summary>The action runs exactly once after completion, failure or explicit unsubscription.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task FinallyRunsExactlyOnceForEveryTerminationPath() =>
        await Assert.That(static () => Gen.Int.Array[0, SourceLimit].Sample(static values =>
            MatchesTermination(values, null, false)
            && MatchesTermination(values, new InvalidOperationException("Source failed"), false)
            && MatchesTermination(values, null, true))).ThrowsNothing();

    /// <summary>Checks the effect and notifications for one way a subscription can end.</summary>
    /// <param name="values">Values sent before termination.</param>
    /// <param name="error">A terminal error, if the source fails.</param>
    /// <param name="disconnect">Whether disposal is the first terminal operation.</param>
    /// <returns>Whether only the expected values and terminal notifications arrived.</returns>
    private static bool MatchesTermination(int[] values, Exception? error, bool disconnect)
    {
        using Signal<int> source = new();
        RecordingWitness<int> recording = new();
        var runs = 0;
        var subscription = source.Finally(() => runs++).Subscribe(recording);
        foreach (var value in values)
        {
            source.OnNext(value);
        }

        var runsBeforeTermination = runs;
        if (disconnect)
        {
            subscription.Dispose();
        }

        if (error is null)
        {
            source.OnCompleted();
        }
        else
        {
            source.OnError(error);
        }

        var runsAfterTermination = runs;
        subscription.Dispose();
        var expectedCompletions = error is null && !disconnect ? 1 : 0;
        return (runsBeforeTermination, runsAfterTermination, runs, recording.Completed) == (0, 1, 1, expectedCompletions)
            && recording.Values.SequenceEqual(values)
            && recording.Errors.SequenceEqual(error is null ? [] : [error]);
    }
}
