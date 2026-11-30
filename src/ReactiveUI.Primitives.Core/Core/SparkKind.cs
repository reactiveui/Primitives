// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives.Core;

/// <summary>Indicates the type of a spark.</summary>
public enum SparkKind
{
    /// <summary>Represents an OnNext spark.</summary>
    OnNext = 0,

    /// <summary>Represents an OnError spark.</summary>
    OnError = 1,

    /// <summary>Represents an OnCompleted spark.</summary>
    OnCompleted = 2,
}
