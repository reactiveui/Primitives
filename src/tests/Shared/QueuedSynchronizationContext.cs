// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>A synchronization context that queues posted callbacks until the test runs them.</summary>
internal sealed class QueuedSynchronizationContext : SynchronizationContext
{
    /// <summary>The posted callbacks not yet run.</summary>
    private readonly Queue<(SendOrPostCallback Callback, object? State)> _posted = new();

    /// <summary>Gets the number of callbacks waiting to run.</summary>
    internal int PendingCount => _posted.Count;

    /// <inheritdoc/>
    public override void Post(SendOrPostCallback d, object? state) => _posted.Enqueue((d, state));

    /// <summary>Runs every posted callback, including any posted while the queue drains.</summary>
    internal void RunAll()
    {
        while (_posted.TryDequeue(out var posted))
        {
            posted.Callback(posted.State);
        }
    }
}
