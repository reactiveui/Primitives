// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks that the scan emits the seed and every accumulated value.</summary>
public partial class ScanWithInitialTests
{
    /// <summary>The longest generated stream.</summary>
    private const int PropertyLimit = 36;

    /// <summary>The scan emits all prefix reductions, starting with the empty prefix.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ScanMatchesTheReductionsOfEveryPrefix() =>
        await Assert.That(static () => Gen.Select(Gen.Int[-PropertyLimit, PropertyLimit].Array[0, PropertyLimit], Gen.Int[-PropertyLimit, PropertyLimit])
            .Sample(static (values, seed) =>
            {
                var expected = Enumerable.Range(0, values.Length + 1).Select(count => seed + values.Take(count).Sum());
                List<int> actual = [];
                var completed = 0;
                using var subscription = values.FromArray().ScanWithInitial(seed, static (left, right) => left + right)
                    .Subscribe(actual.Add, () => completed++);
                return completed == 1 && actual.SequenceEqual(expected);
            })).ThrowsNothing();
}
