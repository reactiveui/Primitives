// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests the Primitives alias for a group of disposables that are disposed together.</summary>
public class PocketTests
{
    /// <summary>Every constructor shape holds its disposables and the pocket forwards the collection members.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task Constructors_HoldDisposablesAndForwardCollectionMembers() =>
        DisposableGroupChecks.AssertConstructorsHoldTheirDisposablesAsync(Constructors());

    /// <summary>Add, Remove, Clear and Dispose release the held disposables.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task Mutations_ReleaseTheHeldDisposables() =>
        DisposableGroupChecks.AssertMutationsReleaseTheHeldDisposablesAsync(Constructors());

    /// <summary>Gets the pocket's constructors.</summary>
    /// <returns>The constructors.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static DisposableGroupConstructors<Pocket> Constructors() =>
        new(
            static () => new(),
            static (first, second) => new(first, second),
            static (first, second, third) => new(first, second, third),
            static disposables => new(disposables));
}
