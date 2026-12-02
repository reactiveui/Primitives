// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Text.Json.Serialization;

namespace ReactiveUI.Primitives.OccasionallyConnected.Tests;

/// <summary>Identifies the reading kind.</summary>
[JsonConverter(typeof(JsonStringEnumConverter<ReadingKind>))]
internal enum ReadingKind
{
    /// <summary>A temperature reading.</summary>
    Temperature = 0,
}
