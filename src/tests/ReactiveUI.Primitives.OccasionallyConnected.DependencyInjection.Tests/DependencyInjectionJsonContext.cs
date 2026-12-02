// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text.Json.Serialization;

namespace ReactiveUI.Primitives.OccasionallyConnected.DependencyInjection.Tests;

/// <summary>Source-generated JSON metadata for dependency-injection tests.</summary>
[JsonSerializable(typeof(DependencyInjectionTestDoubles.CounterInput))]
[JsonSerializable(typeof(DependencyInjectionTestDoubles.CounterState))]
internal sealed partial class DependencyInjectionJsonContext : JsonSerializerContext;
