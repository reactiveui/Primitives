// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks shared state and its read-only projection for sequences of assignments and refreshes.</summary>
public partial class StateSignalTests
{
    /// <summary>The longest generated edit sequence.</summary>
    private const int ScriptLimit = 36;

    /// <summary>Refresh repeats the current value, and late subscriptions see the latest state and projection.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ChangesAndRefreshesFollowTheStateModel() =>
        await Assert.That(static () => Gen.Select(Gen.Int, Gen.Select(Gen.Bool, Gen.Int[-ScriptLimit, ScriptLimit]).Array[0, ScriptLimit])
            .Sample(static (initial, edits) =>
            {
                using StateSignal<int> state = new(initial);
                using var projection = state.ToReadOnlyState(static value => ~value);
                var expected = initial;
                List<int> changes = [initial];
                RecordingWitness<int> recording = new();
                using var subscription = state.Changed.Subscribe(recording);
                foreach (var (refresh, value) in edits)
                {
                    if (refresh)
                    {
                        state.Refresh();
                        changes.Add(expected);
                    }
                    else
                    {
                        state.Value = value;
                        changes.Add(value);
                        expected = value;
                    }

                    if (state.Value != expected || !state.TryGetValue(out var observed) || observed != expected || projection.Value != ~expected
                        || !RecordingWitness<int>.Run(state.Changed).Values.SequenceEqual([expected]))
                    {
                        return false;
                    }
                }

                state.OnCompleted();
                return state.Value == expected && projection.Value == ~expected && recording.CompletedWith(changes);
            })).ThrowsNothing();
}
