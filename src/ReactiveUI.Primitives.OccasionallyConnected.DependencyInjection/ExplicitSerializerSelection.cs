// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using Microsoft.Extensions.DependencyInjection;

namespace ReactiveUI.Primitives.OccasionallyConnected.DependencyInjection;

/// <summary>Stores a validated explicit payload serializer selection.</summary>
/// <param name="ServiceType">The selected payload serializer service type.</param>
/// <param name="Descriptor">The effective singleton descriptor captured during configuration.</param>
internal sealed record ExplicitSerializerSelection(Type ServiceType, ServiceDescriptor Descriptor);
