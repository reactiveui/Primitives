// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Diagnostics;
using CsCheck;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Property-based checks for the timestamp and duration conversions in <see cref="Sequencer"/>.</summary>
public partial class SequencerTests
{
    /// <summary>The largest timestamp frequency generated for the conversion checks.</summary>
    private const long MaximumFrequency = 1_000_000_000_000;

    /// <summary>The bound of the small values generated around zero.</summary>
    private const long SmallRange = 1000;

    /// <summary>Keeps the generated tick counts small enough that the round trip never saturates.</summary>
    private const long RoundTripDivisor = 1000;

    /// <summary>Generates longs that favour the extremes and values around zero.</summary>
    private static readonly Gen<long> ExtremeLongs = Gen.OneOf(
        Gen.Long,
        Gen.Long[-SmallRange, SmallRange],
        Gen.OneOf(long.MinValue, long.MaxValue, 0L, -1L, 1L, long.MaxValue - 1, long.MinValue + 1));

    /// <summary>Generates durations whose tick counts favour the extremes.</summary>
    private static readonly Gen<TimeSpan> ExtremeDurations = ExtremeLongs.Select(TimeSpan.FromTicks);

    /// <summary>Generates timestamp frequencies from one tick per second up to a trillion.</summary>
    private static readonly Gen<long> Frequencies = Gen.OneOf(
        Gen.Long[1, MaximumFrequency],
        Gen.Long[1, SmallRange],
        Gen.OneOf(1L, SmallRange, 10_000_000L, 1_000_000_000L, MaximumFrequency, Stopwatch.Frequency));

    /// <summary>Normalizing a duration never gives a negative value and keeps non-negative durations as they are.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task Normalize_WhenGivenAnyDuration_ThenIsNeverNegativeAndKeepsNonNegativeValues() =>
        await Assert.That(static () => ExtremeDurations.Sample(static duration =>
        {
            var normalized = Sequencer.Normalize(duration);

            return normalized >= TimeSpan.Zero
                && (duration < TimeSpan.Zero ? normalized == TimeSpan.Zero : normalized == duration);
        })).ThrowsNothing();

    /// <summary>Converting a duration to timestamp ticks is non-negative, zero only for non-positive input, and monotone.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ToTimestampDelta_WhenGivenAnyDurations_ThenIsNonNegativeAndMonotone() =>
        await Assert.That(static () => Gen.Select(ExtremeDurations, ExtremeDurations).Sample(static (first, second) =>
        {
            var low = first <= second ? first : second;
            var high = first <= second ? second : first;
            var lowDelta = Sequencer.ToTimestampDelta(low);
            var highDelta = Sequencer.ToTimestampDelta(high);

            return lowDelta >= 0
                && highDelta >= lowDelta
                && (low <= TimeSpan.Zero ? lowDelta == 0 : lowDelta >= 1)
                && Sequencer.ToTimestampDelta(TimeSpan.MaxValue) >= highDelta;
        })).ThrowsNothing();

    /// <summary>Converting timestamp ticks to a duration is non-negative, monotone, at least one tick for positive input, and exact below saturation.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ToTimeSpanDelta_WhenGivenAnyDeltaAndFrequency_ThenMatchesTheRoundedUpModel() =>
        await Assert.That(static () => Gen.Select(ExtremeLongs, ExtremeLongs, Frequencies).Sample(static (first, second, frequency) =>
        {
            var low = Math.Min(first, second);
            var high = Math.Max(first, second);
            var lowSpan = Sequencer.ToTimeSpanDelta(low, frequency);
            var highSpan = Sequencer.ToTimeSpanDelta(high, frequency);

            return lowSpan >= TimeSpan.Zero
                && highSpan >= lowSpan
                && (low <= 0 || lowSpan.Ticks >= 1)
                && MatchesModel(high, frequency, highSpan);
        })).ThrowsNothing();

    /// <summary>A sub-second remainder that overflows a long once scaled to ticks still converts to the rounded-up duration.</summary>
    /// <param name="delta">The timestamp delta.</param>
    /// <param name="frequency">The timestamp ticks per second.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    [Arguments(135_302_944_479_086_764L, MaximumFrequency)]
    [Arguments(MaximumFrequency - 1, MaximumFrequency)]
    [Arguments(long.MaxValue - 1, long.MaxValue)]
    public async Task ToTimeSpanDelta_WhenTheScaledRemainderOverflowsALong_ThenMatchesTheRoundedUpModel(long delta, long frequency) =>
        await Assert.That(MatchesModel(delta, frequency, Sequencer.ToTimeSpanDelta(delta, frequency))).IsTrue();

    /// <summary>A duration survives the trip to timestamp ticks and back, only ever rounding up by at most one timestamp unit.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task ToTimeSpanDelta_WhenGivenTheTimestampDeltaOfADuration_ThenRoundsTheDurationUpByAtMostOneUnit() =>
        await Assert.That(static () => Gen.Long[0, long.MaxValue / RoundTripDivisor].Sample(static ticks =>
        {
            var duration = TimeSpan.FromTicks(ticks);
            var roundTrip = Sequencer.ToTimeSpanDelta(Sequencer.ToTimestampDelta(duration));
            var unitTicks = (TimeSpan.TicksPerSecond + Stopwatch.Frequency - 1) / Stopwatch.Frequency;

            return duration == TimeSpan.Zero
                ? roundTrip == TimeSpan.Zero
                : roundTrip >= duration && roundTrip.Ticks - duration.Ticks <= unitTicks;
        })).ThrowsNothing();

    /// <summary>Adding a duration to a timestamp saturates at the largest long and never wraps, for any timestamp including negative ones.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task AddTimestamp_WhenGivenAnyTimestampAndDuration_ThenSaturatesWithoutWrapping() =>
        await Assert.That(static () => Gen.Select(ExtremeLongs, ExtremeDurations).Sample(static (timestamp, duration) =>
        {
            var result = Sequencer.AddTimestamp(timestamp, duration);
            var expected = (Int128)timestamp + Sequencer.ToTimestampDelta(duration);
            var saturated = expected > long.MaxValue ? long.MaxValue : (long)expected;

            return result >= timestamp
                && result == saturated
                && (duration > TimeSpan.Zero || result == timestamp);
        })).ThrowsNothing();

    /// <summary>The remaining time until a due timestamp is never negative and is zero only when the timestamp is not in the future, even when the difference overflows.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TimeUntil_WhenGivenAnyPairOfTimestamps_ThenIsZeroOnlyWhenNotInTheFuture() =>
        await Assert.That(static () => Gen.Select(ExtremeLongs, ExtremeLongs).Sample(static (due, now) =>
        {
            var remaining = Sequencer.TimeUntil(due, now);

            return remaining >= TimeSpan.Zero
                && (due > now ? remaining > TimeSpan.Zero : remaining == TimeSpan.Zero);
        })).ThrowsNothing();

    /// <summary>The remaining time grows as the due timestamp moves further into the future.</summary>
    /// <returns>A task representing the asynchronous operation.</returns>
    [Test]
    public async Task TimeUntil_WhenTheDueTimestampMovesLater_ThenTheRemainingTimeNeverShrinks() =>
        await Assert.That(static () => Gen.Select(ExtremeLongs, ExtremeLongs, ExtremeLongs).Sample(static (first, second, now) =>
        {
            var early = Math.Min(first, second);
            var late = Math.Max(first, second);

            return Sequencer.TimeUntil(late, now) >= Sequencer.TimeUntil(early, now);
        })).ThrowsNothing();

    /// <summary>Checks a timestamp-to-duration result against exact integer arithmetic when the result does not saturate.</summary>
    /// <param name="delta">The timestamp delta that was converted.</param>
    /// <param name="frequency">The timestamp ticks per second.</param>
    /// <param name="actual">The converted duration.</param>
    /// <returns><see langword="true"/> when the result matches the model.</returns>
    private static bool MatchesModel(long delta, long frequency, TimeSpan actual)
    {
        if (delta <= 0)
        {
            return actual == TimeSpan.Zero;
        }

        return delta / frequency >= TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerSecond
            ? actual == TimeSpan.MaxValue
            : actual.Ticks == (long)Int128.Max(1, (((Int128)delta * TimeSpan.TicksPerSecond) + frequency - 1) / frequency);
    }
}
