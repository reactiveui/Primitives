// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Reports the per-publication observer dispatch outcome.</summary>
internal enum ObserverNotificationPublishResult
{
    /// <summary>The dispatcher or subscription has already reached a terminal state.</summary>
    Stopped = 0,

    /// <summary>The notification was queued for at least one observer.</summary>
    Queued = 1,

    /// <summary>The notification replaced queued state for at least one observer.</summary>
    Coalesced = 2,

    /// <summary>At least one observer was disconnected by the publication.</summary>
    Disconnected = 3,

    /// <summary>The scheduler rejected the drain work, but the subscription can reschedule later.</summary>
    SchedulerRejected = 4,
}
