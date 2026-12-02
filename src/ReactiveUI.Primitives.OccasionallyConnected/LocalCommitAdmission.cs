// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Identifies one bounded local commit admission reservation.</summary>
/// <param name="StreamId">The admitted stream identity.</param>
/// <param name="RetainedBytes">The retained bytes reserved for the admission.</param>
/// <param name="SignalId">The capacity signal identity that accepted the admission.</param>
internal readonly record struct LocalCommitAdmission(StreamId StreamId, long RetainedBytes, Guid SignalId);
