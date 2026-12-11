// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.R3Bridge.Generator;

/// <summary>Whether a library the bridge adapts is referenced, and whether its types fit the generated code.</summary>
internal enum BridgeLibrary
{
    /// <summary>No type carries the library's names.</summary>
    Absent = 0,

    /// <summary>The library's types have every member the generated bridge uses.</summary>
    Compatible = 1,

    /// <summary>Types carry the library's names but lack members the generated bridge uses.</summary>
    Incompatible = 2,
}
