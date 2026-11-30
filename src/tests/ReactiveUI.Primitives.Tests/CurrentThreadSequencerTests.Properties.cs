// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Concurrency;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Checks current-thread scheduling when work queues more work.</summary>
public partial class CurrentThreadSequencerTests
{
    /// <summary>The maximum number of first-level callbacks.</summary>
    private const int RootLimit = 16;

    /// <summary>The most children a first-level callback can enqueue.</summary>
    private const int ChildLimit = 6;

    /// <summary>Sibling callbacks run in order before any callback they enqueue, and the outer schedule drains the queue.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task NestedSchedulingMatchesBreadthFirstOrder() =>
        await Assert.That(static () => Gen.Int[0, ChildLimit].Array[0, RootLimit].Sample(static counts =>
        {
            var sequencer = Sequencer.CurrentThread;
            List<(int Parent, int Child)> actual = [];
            List<(int Parent, int Child)> expected = [];
            List<IDisposable> children = [];
            using var root = sequencer.Schedule(() =>
            {
                for (var index = 0; index < counts.Length; index++)
                {
                    var parent = index;
                    children.Add(sequencer.Schedule(() =>
                    {
                        actual.Add((parent, -1));
                        for (var child = 0; child < counts[parent]; child++)
                        {
                            var childId = child;
                            children.Add(sequencer.Schedule(() => actual.Add((parent, childId))));
                        }
                    }));
                }
            });

            for (var parent = 0; parent < counts.Length; parent++)
            {
                expected.Add((parent, -1));
            }

            for (var parent = 0; parent < counts.Length; parent++)
            {
                for (var child = 0; child < counts[parent]; child++)
                {
                    expected.Add((parent, child));
                }
            }

            foreach (var handle in children)
            {
                handle.Dispose();
            }

            return actual.SequenceEqual(expected);
        })).ThrowsNothing();
}
