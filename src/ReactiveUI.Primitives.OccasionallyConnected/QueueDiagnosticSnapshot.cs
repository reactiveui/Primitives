// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Stores a bounded per-stream queue diagnostic aggregate.</summary>
/// <param name="PendingOperations">The pending operation count.</param>
/// <param name="PendingBytes">The retained pending bytes.</param>
/// <param name="Revision">The monotonic diagnostic revision that produced this aggregate.</param>
internal readonly record struct QueueDiagnosticSnapshot(long PendingOperations, long PendingBytes, long Revision);
