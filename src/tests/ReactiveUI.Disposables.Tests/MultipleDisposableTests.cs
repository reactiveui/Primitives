// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Tests the group of disposables that are disposed together.</summary>
public class MultipleDisposableTests
{
    /// <summary>Every constructor shape holds its disposables and the group forwards the collection members.</summary>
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

    /// <summary>The factory disposes its non-null disposables once and rejects a null array.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task Create_DisposesNonNullEntriesOnce()
    {
        var disposals = 0;
        var group = MultipleDisposable.Create(new ActionDisposable(() => disposals++), null!);

        group.Dispose();
        group.Dispose();

        await Assert.That(disposals).IsEqualTo(1);
        await Assert.That(static () => MultipleDisposable.Create(null!)).Throws<ArgumentNullException>();
    }

    /// <summary>Gets the group's constructors.</summary>
    /// <returns>The constructors.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static DisposableGroupConstructors<MultipleDisposable> Constructors() =>
        new(
            static () => new(),
            static (first, second) => new(first, second),
            static (first, second, third) => new(first, second, third),
            static disposables => new(disposables));
}
