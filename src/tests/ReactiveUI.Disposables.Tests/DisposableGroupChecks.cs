// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Collections;
using ReactiveUI.Primitives.Disposables;

namespace ReactiveUI.Disposables.Tests;

/// <summary>Checks shared by every group of disposables that are disposed together.</summary>
internal static class DisposableGroupChecks
{
    /// <summary>The number of disposables held by the two-item constructor.</summary>
    private const int TwoItems = 2;

    /// <summary>The number of disposables held by the three-item constructor.</summary>
    private const int ThreeItems = 3;

    /// <summary>Checks every constructor holds its disposables and the group forwards the collection members.</summary>
    /// <typeparam name="TGroup">The group type.</typeparam>
    /// <param name="constructors">The group's constructors.</param>
    /// <returns>A task that finishes when the checks are done.</returns>
    internal static async Task AssertConstructorsHoldTheirDisposablesAsync<TGroup>(DisposableGroupConstructors<TGroup> constructors)
        where TGroup : ICollection<IDisposable>, IsDisposed, IDisposable
    {
        FlagDisposable first = new();
        FlagDisposable second = new();
        FlagDisposable third = new();
        var empty = constructors.Empty();
        var pair = constructors.Pair(first, second);
        var triple = constructors.Triple(first, second, third);
        var array = constructors.FromArray([first]);
        var target = new IDisposable[ThreeItems];

        triple.CopyTo(target, 0);
        List<IDisposable> enumerated = [];
        foreach (var item in (IEnumerable)triple)
        {
            enumerated.Add((IDisposable)item);
        }

        await Assert.That(empty.Count).IsEqualTo(0);
        await Assert.That(pair.Count).IsEqualTo(TwoItems);
        await Assert.That(triple.Count).IsEqualTo(ThreeItems);
        await Assert.That(array.Contains(first)).IsTrue();
        await Assert.That(triple.IsReadOnly).IsFalse();
        await Assert.That(target.SequenceEqual([first, second, third])).IsTrue();
        await Assert.That(enumerated.SequenceEqual([first, second, third])).IsTrue();
        await Assert.That(() => constructors.FromArray(null!)).Throws<ArgumentNullException>();
    }

    /// <summary>Checks Add, Remove, Clear and Dispose release the held disposables.</summary>
    /// <typeparam name="TGroup">The group type.</typeparam>
    /// <param name="constructors">The group's constructors.</param>
    /// <returns>A task that finishes when the checks are done.</returns>
    internal static async Task AssertMutationsReleaseTheHeldDisposablesAsync<TGroup>(DisposableGroupConstructors<TGroup> constructors)
        where TGroup : ICollection<IDisposable>, IsDisposed, IDisposable
    {
        FlagDisposable removed = new();
        FlagDisposable cleared = new();
        FlagDisposable disposed = new();
        var group = constructors.FromArray([removed]);

        var wasRemoved = group.Remove(removed);
        group.Add(cleared);
        group.Clear();
        group.Add(disposed);
        group.Dispose();

        await Assert.That(wasRemoved).IsTrue();
        await Assert.That(removed.IsDisposed).IsTrue();
        await Assert.That(cleared.IsDisposed).IsTrue();
        await Assert.That(disposed.IsDisposed).IsTrue();
        await Assert.That(group.IsDisposed).IsTrue();
    }
}
