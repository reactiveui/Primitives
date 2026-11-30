// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks partitioning against two complementary LINQ filters.</summary>
public partial class PartitionObservableTests
{
    /// <summary>The longest generated stream.</summary>
    private const int PropertyLimit = 36;

    /// <summary>Each value arrives in exactly one partition, with the original order preserved in both.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task PartitionMatchesComplementaryFilters() =>
        await Assert.That(static () => Gen.Select(Gen.Int[-PropertyLimit, PropertyLimit].Array[0, PropertyLimit], Gen.Int[-PropertyLimit, PropertyLimit])
            .Sample(static (values, threshold) =>
            {
                using Subject<int> source = new();
                var (matching, other) = source.Partition(value => value < threshold);
                List<int> first = [];
                List<int> second = [];
                var completions = 0;
                using var firstSubscription = matching.Subscribe(first.Add, () => completions++);
                using var secondSubscription = other.Subscribe(second.Add, () => completions++);
                foreach (var value in values)
                {
                    source.OnNext(value);
                }

                source.OnCompleted();
                return completions == Two && first.SequenceEqual(values.Where(value => value < threshold))
                    && second.SequenceEqual(values.Where(value => value >= threshold));
            })).ThrowsNothing();
}
