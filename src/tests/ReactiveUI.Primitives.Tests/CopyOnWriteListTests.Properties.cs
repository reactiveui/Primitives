// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;
using ReactiveUI.Primitives.Advanced;

namespace ReactiveUI.Primitives.Tests;

/// <summary>Compares the observer list's updates and independence against a mutable list.</summary>
public class CopyOnWriteListTests
{
    /// <summary>The longest generated operation sequence.</summary>
    private const int ScriptLimit = 40;

    /// <summary>A small value range creates frequent duplicates and absent removals.</summary>
    private const int ValueLimit = 4;

    /// <summary>Mutations preserve sequence order and leave every prior list unchanged.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task AddAndRemoveMatchListWithoutChangingEarlierSnapshots() =>
        await Assert.That(static () => Gen.Select(Gen.Bool, Gen.Int[-ValueLimit, ValueLimit]).Array[0, ScriptLimit]
            .Sample(static script =>
            {
                var actual = CopyOnWriteList<int>.Empty;
                List<int> model = [];
                foreach (var (add, value) in script)
                {
                    var previous = actual;
                    var before = model.ToArray();
                    if (actual.IndexOf(value) != model.IndexOf(value))
                    {
                        return false;
                    }

                    if (add)
                    {
                        actual = actual.Add(value);
                        model.Add(value);
                    }
                    else
                    {
                        actual = actual.Remove(value);
                        _ = model.Remove(value);
                    }

                    if (!previous.Items.SequenceEqual(before) || !actual.Items.SequenceEqual(model))
                    {
                        return false;
                    }
                }

                return actual.Items.SequenceEqual(model);
            })).ThrowsNothing();
}
