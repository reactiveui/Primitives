// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>Checks that a scheduler runs each live piece of work exactly once, and never runs cancelled work.</summary>
internal static class SequencerScheduleCheck
{
    /// <summary>The longest delay a generated step asks for.</summary>
    private const int MaxDelay = 3;

    /// <summary>The most steps in a generated schedule.</summary>
    private const int MaxSteps = 12;

    /// <summary>Gets a generator of schedules: up to a dozen steps, each due now or a little later, some cancelled.</summary>
    internal static Gen<ScheduleStep[]> Plans { get; } =
        Gen.Select(Gen.Int[0, MaxDelay], Gen.Bool, static (delay, cancel) => new ScheduleStep(delay, cancel)).Array[0, MaxSteps];

    /// <summary>
    /// Schedules every step, cancels the steps marked for it, runs the scheduler to the end, and reports whether each
    /// live step ran exactly once and each cancelled step never ran.
    /// </summary>
    /// <param name="plan">The generated schedule.</param>
    /// <param name="schedule">Schedules an action after a delay and returns the handle that cancels it.</param>
    /// <param name="runAll">Runs every piece of work the scheduler holds, including delayed work.</param>
    /// <returns>Whether the scheduler kept the rules.</returns>
    internal static bool RunsEachLiveItemOnce(ScheduleStep[] plan, Func<int, Action, IDisposable> schedule, Action runAll)
    {
        var runs = new int[plan.Length];
        for (var index = 0; index < plan.Length; index++)
        {
            var slot = index;
            var handle = schedule(plan[index].Delay, () => runs[slot]++);
            if (plan[index].Cancel)
            {
                handle.Dispose();
            }
        }

        runAll();
        for (var index = 0; index < plan.Length; index++)
        {
            if (runs[index] != (plan[index].Cancel ? 0 : 1))
            {
                return false;
            }
        }

        return true;
    }
}
