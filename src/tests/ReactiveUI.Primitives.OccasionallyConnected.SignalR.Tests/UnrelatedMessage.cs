// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.SignalR.Tests;

/// <summary>A host-owned DTO unknown to the carrier serializer.</summary>
/// <param name="Value">The echo value.</param>
public sealed record UnrelatedMessage(string Value);
