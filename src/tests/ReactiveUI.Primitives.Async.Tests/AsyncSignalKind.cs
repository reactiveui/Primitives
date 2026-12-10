// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>A named way to create an async signal, used as test data.</summary>
/// <param name="Name">The name shown in test results.</param>
/// <param name="Create">Creates a new signal of this kind.</param>
public sealed record AsyncSignalKind(string Name, Func<ISignalAsync<int>> Create)
{
    /// <inheritdoc/>
    public override string ToString() => Name;
}
