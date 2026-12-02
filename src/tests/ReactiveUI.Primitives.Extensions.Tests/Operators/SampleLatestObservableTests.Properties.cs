// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks sampled delivery for arbitrary source and trigger interleavings.</summary>
public partial class SampleLatestObservableTests
{
    /// <summary>The maximum length of the interleaving.</summary>
    private const int ScriptLimit = 36;

    /// <summary>Each trigger after the first source value emits the latest value, even if it is unchanged.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task SampleLatestMatchesTheLatestValueAtEveryTrigger() =>
        await Assert.That(static () => Gen.Select(Gen.Bool, Gen.Int).Array[0, ScriptLimit].Sample(static script =>
        {
            using Subject<int> source = new();
            using Subject<object> trigger = new();
            List<int> actual = [];
            List<int> expected = [];
            int? latest = null;
            var completed = 0;
            using var subscription = source.SampleLatest(trigger).Subscribe(actual.Add, () => completed++);
            foreach (var (update, value) in script)
            {
                if (update)
                {
                    source.OnNext(value);
                    latest = value;
                }
                else
                {
                    trigger.OnNext(TriggerToken);
                    if (latest is int sample)
                    {
                        expected.Add(sample);
                    }
                }
            }

            source.OnCompleted();
            return completed == 1 && actual.SequenceEqual(expected);
        })).ThrowsNothing();
}
