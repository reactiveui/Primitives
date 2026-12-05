// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;

namespace ReactiveUI.Primitives.Concurrency;

/// <summary>Provides built-in sequencers for scheduling work over time.</summary>
public static partial class Sequencer
{
    /// <summary>Gets a sequencer that schedules work as soon as possible on the current thread.</summary>
    public static CurrentThreadSequencer CurrentThread => CurrentThreadSequencer.Instance;

    /// <summary>Gets a sequencer that schedules work immediately on the current thread.</summary>
    public static ImmediateSequencer Immediate => ImmediateSequencer.Instance;

    /// <summary>Gets the default queueing sequencer for background work.</summary>
    public static ISequencer Default => TaskPoolSequencer.Default;

    /// <summary>Gets the shared wall-clock time used by real-time sequencers.</summary>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    internal static DateTimeOffset Now => TimeProvider.System.GetUtcNow();

    /// <summary>Gets the current monotonic timestamp used by real-time sequencers.</summary>
    [System.Diagnostics.CodeAnalysis.ExcludeFromCodeCoverage]
    internal static long Timestamp => System.Diagnostics.Stopwatch.GetTimestamp();

    /// <summary>Normalizes the specified <see cref="TimeSpan"/> value to a positive value.</summary>
    /// <param name="timeSpan">The <see cref="TimeSpan"/> value to normalize.</param>
    /// <returns>The specified TimeSpan value if it is zero or positive; otherwise, <see cref="TimeSpan.Zero"/>.</returns>
    public static TimeSpan Normalize(TimeSpan timeSpan) => timeSpan.Ticks < 0 ? TimeSpan.Zero : timeSpan;

    /// <summary>Determines whether <paramref name="sequencer"/> executes work immediately on the calling thread.</summary>
    /// <param name="sequencer">The sequencer to test; may be <see langword="null"/>.</param>
    /// <returns><see langword="true"/> when <paramref name="sequencer"/> is an <see cref="ImmediateSequencer"/>; otherwise, <see langword="false"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static bool IsImmediate(ISequencer? sequencer) => sequencer is ImmediateSequencer;

    /// <summary>Adds a relative duration to an absolute monotonic timestamp.</summary>
    /// <param name="timestamp">Absolute monotonic timestamp.</param>
    /// <param name="dueTime">Relative duration.</param>
    /// <returns>The absolute timestamp after the duration.</returns>
    internal static long AddTimestamp(long timestamp, TimeSpan dueTime)
    {
        var delta = ToTimestampDelta(dueTime);
        if (delta == 0)
        {
            return timestamp;
        }

        // Compare against long.MaxValue - delta: long.MaxValue - timestamp overflows for negative timestamps.
        return timestamp > long.MaxValue - delta ? long.MaxValue : timestamp + delta;
    }

    /// <summary>Calculates the remaining wall time until a monotonic timestamp.</summary>
    /// <param name="dueTimestamp">Absolute monotonic timestamp.</param>
    /// <returns>The remaining time until <paramref name="dueTimestamp"/>.</returns>
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    internal static TimeSpan TimeUntil(long dueTimestamp) => TimeUntil(dueTimestamp, Timestamp);

    /// <summary>Calculates a delay from an explicit monotonic clock reading.</summary>
    /// <param name="dueTimestamp">The absolute due timestamp.</param>
    /// <param name="timestamp">The current clock reading.</param>
    /// <returns>The nonnegative remaining delay.</returns>
    internal static TimeSpan TimeUntil(long dueTimestamp, long timestamp)
    {
        if (dueTimestamp <= timestamp)
        {
            return TimeSpan.Zero;
        }

        // Timestamps on opposite sides of zero can differ by more than long.MaxValue, so the subtraction wraps negative; saturate instead of reporting no delay.
        var delta = unchecked(dueTimestamp - timestamp);
        return ToTimeSpanDelta(delta < 0 ? long.MaxValue : delta);
    }

    /// <summary>Converts a monotonic timestamp delta to a relative duration.</summary>
    /// <param name="timestampDelta">Monotonic timestamp delta.</param>
    /// <returns>The duration represented by <paramref name="timestampDelta"/>.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal static TimeSpan ToTimeSpanDelta(long timestampDelta) =>
        ToTimeSpanDelta(timestampDelta, System.Diagnostics.Stopwatch.Frequency);

    /// <summary>Converts a timestamp delta counted at <paramref name="frequency"/> ticks per second to a relative duration.</summary>
    /// <param name="timestampDelta">Timestamp delta.</param>
    /// <param name="frequency">Timestamp ticks per second.</param>
    /// <returns>The duration represented by <paramref name="timestampDelta"/>, saturating at <see cref="TimeSpan.MaxValue"/>.</returns>
    internal static TimeSpan ToTimeSpanDelta(long timestampDelta, long frequency)
    {
        if (timestampDelta <= 0)
        {
            return TimeSpan.Zero;
        }

        var seconds = timestampDelta / frequency;
        if (seconds >= TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerSecond)
        {
            return TimeSpan.MaxValue;
        }

        // Integer arithmetic: scaling through double rounds a representable duration up to the next tick.
        var remainder = timestampDelta % frequency;

        // Above this frequency the scaled remainder can pass long.MaxValue, so decimal holds it exactly instead.
        var fraction = frequency <= long.MaxValue / (TimeSpan.TicksPerSecond + 1)
            ? ((remainder * TimeSpan.TicksPerSecond) + frequency - 1) / frequency
            : (long)decimal.Ceiling((decimal)remainder * TimeSpan.TicksPerSecond / frequency);
        var ticks = (seconds * TimeSpan.TicksPerSecond) + fraction;
        return TimeSpan.FromTicks(Math.Max(1, ticks));
    }

    /// <summary>Converts a relative duration to monotonic timestamp ticks.</summary>
    /// <param name="dueTime">Relative duration.</param>
    /// <returns>Timestamp ticks representing <paramref name="dueTime"/>.</returns>
    internal static long ToTimestampDelta(TimeSpan dueTime)
    {
        var normalized = Normalize(dueTime);
        if (normalized == TimeSpan.Zero)
        {
            return 0;
        }

        var frequency = System.Diagnostics.Stopwatch.Frequency;
        var seconds = normalized.Ticks / TimeSpan.TicksPerSecond;
        if (seconds >= long.MaxValue / frequency)
        {
            return long.MaxValue;
        }

        // Integer arithmetic: scaling through double rounds a representable duration up to the next unit.
        var delta = (seconds * frequency)
                    + ((((normalized.Ticks % TimeSpan.TicksPerSecond) * frequency) + TimeSpan.TicksPerSecond - 1)
                       / TimeSpan.TicksPerSecond);
        return Math.Max(1, delta);
    }
}
