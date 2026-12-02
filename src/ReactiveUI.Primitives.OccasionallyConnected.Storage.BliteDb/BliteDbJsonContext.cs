// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text.Json.Serialization;

namespace ReactiveUI.Primitives.OccasionallyConnected.Storage.BliteDb;

/// <summary>Provides source-generated JSON metadata for BLite store records.</summary>
[JsonSerializable(typeof(BliteDbLocalStoreAdapter.StoreDocument))]
[JsonSerializable(typeof(PayloadEnvelope))]
[JsonSerializable(typeof(StreamId))]
internal sealed partial class BliteDbJsonContext : JsonSerializerContext;
