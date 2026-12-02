// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Exposes committed local state paired with the durable pending queue snapshot from the same mutation boundary.</summary>
/// <typeparam name="TState">The local state type.</typeparam>
internal interface IOccasionallyConnectedCommittedStateQueueSnapshots<TState>
{
    /// <summary>Gets paired committed-state and pending-queue snapshots.</summary>
    IObservable<OccasionallyConnectedCommittedStateQueueSnapshot<TState>> CommittedStateQueueSnapshots { get; }
}
