// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics;
using CsCheck;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks for <see cref="SequencerClock"/> rescaling, <see cref="VirtualTimeStopwatch"/> and the immediacy extension.</summary>
public partial class SequencerClockTests
{
    /// <summary>The largest provider frequency generated.</summary>
    private const long MaximumFrequency = 1_000_000_000_000;

    /// <summary>The largest number of elapsed seconds generated, small enough that rescaling cannot overflow a long.</summary>
    private const long MaximumElapsedSeconds = 1_000_000;

    /// <summary>Divides the largest long to leave headroom for the start timestamp.</summary>
    private const long TimestampHeadroom = 4;

    /// <summary>Divides the largest long to leave headroom for the summed steps.</summary>
    private const long StepHeadroom = 64;

    /// <summary>Divides the elapsed-second budget across the generated steps.</summary>
    private const long ElapsedHeadroom = 32;

    /// <summary>The most forward steps generated in one scenario.</summary>
    private const int MaximumSteps = 8;

    /// <summary>Divides the latest date to give the virtual start a wide margin.</summary>
    private const long VirtualStartDivisor = 2;

    /// <summary>Divides each generated step so the summed virtual time stays in range.</summary>
    private const long VirtualStepDivisor = 8;

    /// <summary>Generates provider frequencies, including the stopwatch frequency itself.</summary>
    private static readonly Gen<long> Frequencies = Gen.OneOf(
        Gen.Long[1, MaximumFrequency],
        Gen.Long[1, 100],
        Gen.OneOf(1L, 1000L, 10_000_000L, Stopwatch.Frequency, MaximumFrequency));

    /// <summary>Generates a frequency with a starting timestamp and a series of forward steps in provider ticks.</summary>
    private static readonly Gen<(long Frequency, long Start, List<long> Steps)> Scenarios =
        Frequencies.SelectMany(static frequency => Gen.Select(
            Gen.Const(frequency),
            Gen.Long[0, long.MaxValue / TimestampHeadroom],
            Gen.Long[0, Math.Min(long.MaxValue / StepHeadroom, frequency * MaximumElapsedSeconds / ElapsedHeadroom)].List[0, MaximumSteps]));

    /// <summary>The clock reports non-decreasing timestamps that equal the exact rescaled elapsed ticks since it was created.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task GetTimestamp_WhenTheProviderAdvances_ThenIsMonotoneAndRescalesExactly() =>
        await Assert.That(static () => Scenarios.Sample(static scenario =>
        {
            SettableTimeProvider provider = new(scenario.Frequency) { Timestamp = scenario.Start };
            SequencerClock clock = new(provider);
            var previous = clock.GetTimestamp();
            long elapsed = 0;
            var ok = scenario.Frequency == Stopwatch.Frequency || previous == 0;

            foreach (var step in scenario.Steps)
            {
                provider.Timestamp += step;
                elapsed += step;
                var current = clock.GetTimestamp();
                var expected = scenario.Frequency == Stopwatch.Frequency
                    ? scenario.Start + elapsed
                    : (long)((Int128)elapsed * Stopwatch.Frequency / scenario.Frequency);
                ok &= current >= previous && current == expected;
                previous = current;
            }

            return ok;
        })).ThrowsNothing();

    /// <summary>The remaining time on the clock matches the static calculation on the clock's own timestamp and is never negative.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TimeUntil_WhenGivenAnyDueTimestamp_ThenMatchesTheStaticCalculationAndIsNonNegative() =>
        await Assert.That(static () => Gen.Select(Scenarios, Gen.Long[0, long.MaxValue / TimestampHeadroom]).Sample(static (scenario, due) =>
        {
            SettableTimeProvider provider = new(scenario.Frequency) { Timestamp = scenario.Start };
            SequencerClock clock = new(provider);

            foreach (var step in scenario.Steps)
            {
                provider.Timestamp += step;
            }

            var remaining = clock.TimeUntil(due);

            return remaining >= TimeSpan.Zero && remaining == Sequencer.TimeUntil(due, clock.GetTimestamp());
        })).ThrowsNothing();

    /// <summary>The virtual stopwatch reports exactly the virtual time that has passed since it started.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Elapsed_WhenTheVirtualClockMoves_ThenEqualsTheDifferenceFromTheStart() =>
        await Assert.That(static () => Gen.Select(
            Gen.Long[0, DateTime.MaxValue.Ticks / VirtualStartDivisor],
            Gen.Long[0, DateTime.MaxValue.Ticks / TimestampHeadroom].List[0, MaximumSteps]).Sample(static (startTicks, steps) =>
        {
            DateTimeOffset start = new(startTicks, TimeSpan.Zero);
            var now = start;
            VirtualTimeStopwatch stopwatch = new(() => now, start);
            var ok = stopwatch.Elapsed == TimeSpan.Zero;
            long total = 0;

            foreach (var step in steps)
            {
                var scaled = step / VirtualStepDivisor;
                now = now.AddTicks(scaled);
                total += scaled;
                ok &= stopwatch.Elapsed == TimeSpan.FromTicks(total);
            }

            return ok;
        })).ThrowsNothing();
}
