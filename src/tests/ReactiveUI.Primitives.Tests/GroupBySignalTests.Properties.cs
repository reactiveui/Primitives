// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks first-key order and per-group delivery with a non-default comparer.</summary>
public partial class GroupBySignalTests
{
    /// <summary>The longest generated input sequence.</summary>
    private const int InputLimit = 32;

    /// <summary>Generates both cases of three keys so collisions happen frequently.</summary>
    private static readonly Gen<char> Keys = Gen.OneOf(Gen.Char['a', 'c'], Gen.Char['A', 'C']);

    /// <summary>Grouping with a comparer agrees with LINQ, including the first spelling and value order.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task GroupByMatchesLinqWithCaseInsensitiveKeys() =>
        await Assert.That(static () => Keys.Array[0, InputLimit].Sample(static keys =>
        {
            var input = keys.Select(static (key, index) => (Key: key.ToString(), Value: index)).ToArray();
            var expected = input.GroupBy(static item => item.Key, static item => item.Value, StringComparer.OrdinalIgnoreCase).ToArray();
            List<(string Key, RecordingWitness<int> Values)> groups = [];
            List<IDisposable> groupSubscriptions = [];
            var completed = 0;
            try
            {
                using var subscription = input.ToSignal()
                    .GroupBy(static item => item.Key, static item => item.Value, StringComparer.OrdinalIgnoreCase)
                    .Subscribe(
                        group =>
                        {
                            RecordingWitness<int> values = new();
                            groupSubscriptions.Add(group.Subscribe(values));
                            groups.Add((group.Key, values));
                        },
                        () => completed++);

                return completed == 1 && groups.Count == expected.Length
                    && groups.Zip(expected).All(static pair => pair.First.Key == pair.Second.Key && pair.First.Values.CompletedWith(pair.Second));
            }
            finally
            {
                foreach (var subscription in groupSubscriptions)
                {
                    subscription.Dispose();
                }
            }
        })).ThrowsNothing();
}
