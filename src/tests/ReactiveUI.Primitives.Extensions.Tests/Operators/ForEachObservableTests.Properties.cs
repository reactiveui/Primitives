// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks batch flattening against LINQ.</summary>
public partial class ForEachObservableTests
{
    /// <summary>The largest generated batch or batch count.</summary>
    private const int BatchLimit = 12;

    /// <summary>Array pumping and batch flattening retain the order of all non-null batches.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    public async Task ForEachMatchesFlattenedBatches() =>
        await Assert.That(static () => Gen.Int.Array[0, BatchLimit].Array[0, BatchLimit].Sample(static batches =>
        {
            IEnumerable<int>[] inputs = [null!, .. batches, null!];
            List<int> actual = [];
            var completed = 0;
            using var subscription = inputs.FromArray().ForEach().Subscribe(actual.Add, () => completed++);

            return completed == 1 && actual.SequenceEqual(batches.SelectMany(static batch => batch));
        })).ThrowsNothing();
}
