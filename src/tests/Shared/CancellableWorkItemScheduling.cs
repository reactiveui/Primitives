// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>Schedules actions on a sequencer as cancellable work items.</summary>
internal static class CancellableWorkItemScheduling
{
    /// <summary>Schedules an action on a sequencer as a cancellable work item.</summary>
    /// <param name="sequencer">The sequencer.</param>
    /// <param name="delay">How far ahead the work is due, in timestamp units; zero schedules it immediately.</param>
    /// <param name="action">The work.</param>
    /// <returns>The work item, which cancels the work when disposed.</returns>
    internal static IDisposable Schedule(ISequencer sequencer, int delay, Action action)
    {
        CancellableWorkItem item = new(action);
        if (delay == 0)
        {
            sequencer.Schedule(item);
        }
        else
        {
            sequencer.Schedule(item, sequencer.Timestamp + delay);
        }

        return item;
    }
}
