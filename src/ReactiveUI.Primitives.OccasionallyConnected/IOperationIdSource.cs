// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Creates stable local operation identifiers.</summary>
public interface IOperationIdSource
{
    /// <summary>Creates a new operation identifier.</summary>
    /// <returns>The new operation identifier.</returns>
    OperationId New();
}
