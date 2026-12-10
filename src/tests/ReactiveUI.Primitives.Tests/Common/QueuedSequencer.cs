// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Test sequencer that queues scheduled work until drained explicitly.</summary>
internal sealed class QueuedSequencer : ISequencer
{
    /// <summary>A fixed deterministic clock value for the test sequencer.</summary>
    private static readonly DateTimeOffset FixedNow = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    /// <summary>The queue of scheduled work items awaiting drain.</summary>
    private readonly ConcurrentQueue<IWorkItem> _items = new();

    /// <summary>The number of scheduled work items.</summary>
    private int _scheduleCount;

    /// <inheritdoc />
    public DateTimeOffset Now => FixedNow;

    /// <inheritdoc />
    public long Timestamp => FixedNow.Ticks;

    /// <summary>Gets the number of scheduled work items.</summary>
    internal int ScheduleCount => Volatile.Read(ref _scheduleCount);

    /// <inheritdoc />
    public void Schedule(IWorkItem item)
    {
        _ = Interlocked.Increment(ref _scheduleCount);
        _items.Enqueue(item);
    }

    /// <inheritdoc />
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public void Schedule(IWorkItem item, long dueTimestamp) => Schedule(item);

    /// <summary>Executes all queued work items.</summary>
    internal void DrainAll()
    {
        while (_items.TryDequeue(out var item))
        {
            item.Execute();
        }
    }
}
