// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.ObservableEvents.Models;

namespace ReactiveUI.Primitives.ObservableEvents.Tests;

/// <summary>Checks array equality and hashing against the element sequence.</summary>
public sealed partial class EquatableArrayTests
{
    /// <summary>The largest generated array.</summary>
    private const int ArrayLimit = 24;

    /// <summary>Array equality follows the element sequence rather than array identity.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task EqualityAndHashFollowArrayContents() =>
        await Assert.That(static () => Gen.Int.Array[0, ArrayLimit].Sample(static array =>
        {
            EquatableArray<int> original = new(array);
            EquatableArray<int> copy = new((int[])array.Clone());
            EquatableArray<int> extended = new([.. array, 0]);
            EquatableArray<int> reversed = new(array.Reverse().ToArray());

            return original == copy && original.Equals((object)copy) && copy.Equals(original)
                && original.GetHashCode() == copy.GetHashCode() && original != extended
                && (original == reversed) == array.SequenceEqual(array.Reverse())
                && (original == default) == (array.Length == 0);
        })).ThrowsNothing();
}
