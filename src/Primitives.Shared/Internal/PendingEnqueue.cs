// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.Reactive.Internal;
#else
namespace ReactiveUI.Primitives.Internal;
#endif

/// <summary>What happened to an item offered to a queue with a size limit.</summary>
internal enum PendingEnqueue
{
    /// <summary>The item was queued.</summary>
    Queued = 0,

    /// <summary>The item was refused because a terminal notification has been requested.</summary>
    Refused = 1,

    /// <summary>The item was refused because the queue already holds as many items as its limit allows.</summary>
    Full = 2,
}
