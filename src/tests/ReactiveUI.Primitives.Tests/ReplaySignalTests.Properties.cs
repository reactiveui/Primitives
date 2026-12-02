// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Signals;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks bounded and timed replay against a timestamped sequence.</summary>
public partial class ReplaySignalTests
{
    /// <summary>The largest sampled replay buffer or age.</summary>
    private const int ReplayLimit = 10;

    /// <summary>The longest generated stream.</summary>
    private const int ScriptLimit = 36;

    /// <summary>Every late subscriber gets exactly the retained suffix and the original terminal, if any.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task LateSubscriptionsMatchRetainedValuesAndTerminal() =>
        await Assert.That(static () => Gen.Select(
            Gen.Int[0, ReplayLimit],
            Gen.Int[0, ReplayLimit],
            Gen.Bool,
            Gen.Select(Gen.Int, Gen.Int[1, ReplayLimit]).Array[0, ScriptLimit],
            Gen.Bool)
            .Sample(static (size, age, timed, values, fail) =>
            {
                VirtualClock clock = new();
                using var source = timed ? new ReplaySignal<int>(size, TimeSpan.FromTicks(age), clock) : new ReplaySignal<int>(size);
                List<(int Value, long Time)> history = [];
                long now = 0;
                foreach (var (value, delay) in values)
                {
                    clock.AdvanceBy(TimeSpan.FromTicks(delay));
                    now += delay;
                    var live = RecordingWitness<int>.Run(source);
                    if (live.Completed != 0 || live.Errors.Count != 0 || !live.Values.SequenceEqual(Retained(history, now, size, age, timed)))
                    {
                        return false;
                    }

                    source.OnNext(value);
                    history.Add((value, now));
                }

                clock.AdvanceBy(TimeSpan.FromTicks(age));
                var error = new InvalidOperationException("Source failed");
                if (fail)
                {
                    source.OnError(error);
                }
                else
                {
                    source.OnCompleted();
                }

                var late = RecordingWitness<int>.Run(source);
                return !source.HasObservers && late.Values.SequenceEqual(Retained(history, now + age, size, age, timed))
                    && (fail ? late.Completed == 0 && late.Errors.SequenceEqual([error]) : late.Completed == 1 && late.Errors.Count == 0);
            })).ThrowsNothing();

    /// <summary>Returns the retained suffix of the sent values.</summary>
    /// <param name="history">All values with their emission time.</param>
    /// <param name="now">The subscription time.</param>
    /// <param name="size">The maximum retained count.</param>
    /// <param name="age">The inclusive limit on age when timed.</param>
    /// <param name="timed">Whether age limits the retained values.</param>
    /// <returns>The values the subscriber should receive.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static IEnumerable<int> Retained(List<(int Value, long Time)> history, long now, int size, int age, bool timed) =>
        history.Where(entry => !timed || now - entry.Time <= age).TakeLast(size).Select(static entry => entry.Value);
}
