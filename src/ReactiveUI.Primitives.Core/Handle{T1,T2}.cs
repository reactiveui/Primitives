// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

namespace ReactiveUI.Primitives;

/// <summary>Shared delegate handlers for two-argument callbacks.</summary>
/// <typeparam name="T1">The first value type.</typeparam>
/// <typeparam name="T2">The second value type.</typeparam>
public static class Handle<T1, T2>
{
    /// <summary>Callback that ignores both values.</summary>
    public static readonly Action<T1, T2> Ignore = static (_, _) => { };

    /// <summary>Error callback that throws the supplied exception.</summary>
    public static readonly Action<Exception, T1, T2> Throw = static (ex, _, _) => ex.Throw();
}
