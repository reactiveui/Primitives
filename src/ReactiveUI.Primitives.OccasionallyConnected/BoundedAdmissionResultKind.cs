// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Identifies the result of an admission attempt.</summary>
internal enum BoundedAdmissionResultKind
{
    /// <summary>The incoming item was admitted.</summary>
    Admitted = 0,

    /// <summary>The incoming item was rejected.</summary>
    Rejected = 1,

    /// <summary>The incoming item was dropped.</summary>
    DroppedIncoming = 2,
}
