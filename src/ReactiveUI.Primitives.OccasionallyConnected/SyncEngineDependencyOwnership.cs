// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Describes whether the internal synchronization engine owns a dependency lifetime.</summary>
internal enum SyncEngineDependencyOwnership
{
    /// <summary>The engine disposes the dependency during engine disposal.</summary>
    Owned = 0,

    /// <summary>The engine borrows the dependency and leaves its disposal to the caller.</summary>
    Borrowed = 1,
}
