// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks the in-place shuffle contract.</summary>
public class ShuffleObservableTests
{
    /// <summary>The largest generated array.</summary>
    private const int ArrayLimit = 64;

    /// <summary>A small value range makes duplicates common.</summary>
    private const int ValueLimit = 5;

    /// <summary>The original array and null are passed through, without losing or adding any elements.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ShufflePreservesIdentityAndElements() =>
        await Assert.That(static () => Gen.Int[-ValueLimit, ValueLimit].Array[0, ArrayLimit].Sample(static array =>
        {
            var expected = array.Order().ToArray();
            int[][] inputs = [array, null!];
            List<int[]> actual = [];
            var completed = 0;
            using var subscription = inputs.FromArray().Shuffle().Subscribe(actual.Add, () => completed++);

            return completed == 1 && actual.Count == inputs.Length && ReferenceEquals(actual[0], array)
                && actual[1] is null && array.Order().SequenceEqual(expected);
        })).ThrowsNothing();
}
