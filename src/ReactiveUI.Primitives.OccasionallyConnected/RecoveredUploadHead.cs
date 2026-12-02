// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

#if REACTIVE_SHIM
namespace ReactiveUI.Primitives.OccasionallyConnected.Reactive;
#else
namespace ReactiveUI.Primitives.OccasionallyConnected;
#endif

/// <summary>Bounded recovered upload scheduling metadata.</summary>
/// <param name="Priority">The recovered pending upload priority.</param>
/// <param name="NotBeforeUtc">The optional UTC time before which the head is known not to be leaseable.</param>
internal readonly record struct RecoveredUploadHead(int Priority, DateTimeOffset? NotBeforeUtc);
