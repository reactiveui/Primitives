// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Specifies how a subscription handles notification queue overflow.</summary>
internal enum ObserverNotificationOverflowMode
{
    /// <summary>Replaces queued state notifications with the newest state notification.</summary>
    CoalesceLatest = 0,

    /// <summary>Disconnects the observer with a typed overflow error.</summary>
    Disconnect = 1,
}
