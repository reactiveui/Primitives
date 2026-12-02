// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Static helpers for <see cref="BoundedSerializedStreamWorkLane"/>.</summary>
internal sealed partial class BoundedSerializedStreamWorkLane
{
    /// <summary>Queues lane work on the thread pool.</summary>
    /// <param name="action">The action to run.</param>
    private static void QueueWork(Action action) => _ = Task.Run(action);
}
