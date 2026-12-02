// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.OccasionallyConnected.Server;

/// <summary>Describes a trusted durable subscription registration request.</summary>
/// <param name="Identity">The trusted subscription identity.</param>
/// <param name="StartPosition">The initial stream position.</param>
internal sealed record ServerSubscriptionRegistrationRequest(
    ServerSubscriptionIdentity Identity,
    StartPosition StartPosition);
