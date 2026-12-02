// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Contains a bounded FIFO prefix and its full encoded byte count.</summary>
/// <param name="Kind">The reason the prefix is ready, waiting, or blocked.</param>
/// <param name="PrefixCount">The number of FIFO candidates in the planned prefix.</param>
/// <param name="EncodedBytes">The encoded bytes for the prefix, including the envelope.</param>
internal readonly record struct BatchSelectionResult(BatchSelectionResultKind Kind, int PrefixCount, long EncodedBytes);
