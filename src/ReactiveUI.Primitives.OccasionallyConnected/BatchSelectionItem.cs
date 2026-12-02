// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Describes one FIFO candidate using transport-computed encoded bytes.</summary>
/// <param name="ClientSequence">The client-assigned sequence used to preserve FIFO order.</param>
/// <param name="EncodedBytes">The complete caller-computed encoded byte contribution.</param>
internal readonly record struct BatchSelectionItem(long ClientSequence, long EncodedBytes);
