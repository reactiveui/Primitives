// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Concurrency;
using ReactiveUI.Primitives.Tests.Shared;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Tests action scheduling through the generic virtual-time interface.</summary>
public sealed class VirtualTimeSequencerExtensionsTests
{
    /// <summary>Both generic overloads deliver actions at the requested virtual time.</summary>
    /// <param name="absolute">Whether to use the absolute-time overload.</param>
    /// <returns>The test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task Schedule_WhenDeadlineArrives_ThenInvokesTheAction(bool absolute)
    {
        var sequencer = MinimalVirtualClock.Create();
        List<int> pending = [1];
        using var subscription = absolute
            ? sequencer.ScheduleAbsolute(1L, pending.Clear)
            : sequencer.ScheduleRelative(1L, pending.Clear);

        await Assert.That(pending.Count).IsEqualTo(1);
        sequencer.AdvanceBy(1L);
        await Assert.That(pending.Count).IsEqualTo(0);
    }

    /// <summary>
    /// For any schedule of relative and absolute actions with some of them cancelled, starting the clock runs each live
    /// action exactly once and never runs a cancelled one.
    /// </summary>
    /// <returns>The test operation.</returns>
    [Test]
    public async Task AnyScheduleRunsEachLiveActionOnce() =>
        await Assert.That(static () => SequencerScheduleCheck.Plans.Sample(static plan =>
        {
            var sequencer = MinimalVirtualClock.Create();
            return SequencerScheduleCheck.RunsEachLiveItemOnce(
                plan,
                (delay, action) => int.IsEvenInteger(delay)
                    ? sequencer.ScheduleRelative((long)delay, action)
                    : sequencer.ScheduleAbsolute((long)delay, action),
                sequencer.Start);
        })).ThrowsNothing();
}
