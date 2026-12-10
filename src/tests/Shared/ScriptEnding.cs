// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Tests.Shared;

/// <summary>How a generated notification script ends.</summary>
internal enum ScriptEnding
{
    /// <summary>The script stays open.</summary>
    Open = 0,

    /// <summary>The script completes.</summary>
    Completed = 1,

    /// <summary>The script ends with an error.</summary>
    Error = 2,
}
