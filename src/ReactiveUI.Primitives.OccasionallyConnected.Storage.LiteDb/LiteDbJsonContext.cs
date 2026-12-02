// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text.Json.Serialization;

namespace ReactiveUI.Primitives.OccasionallyConnected.Storage.LiteDb;

/// <summary>Provides source-generated JSON metadata for LiteDB store records.</summary>
[JsonSerializable(typeof(LiteDbLocalStoreAdapter.StoreDocument))]
[JsonSerializable(typeof(PayloadEnvelope))]
[JsonSerializable(typeof(StreamId))]
internal sealed partial class LiteDbJsonContext : JsonSerializerContext;
