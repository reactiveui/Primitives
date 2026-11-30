// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Reactive.Subjects;
using System.Runtime.CompilerServices;
using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks sequential projection when the result tasks become ready in different orders.</summary>
public partial class SelectAsyncSequentialObservableTests
{
    /// <summary>The largest number of pending results.</summary>
    private const int InputLimit = 16;

    /// <summary>Source order determines output order, not the order in which projection tasks finish.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task SequentialProjectionPreservesSourceOrder() =>
        Gen.Int.Array[1, InputLimit].SampleAsync(static async ranks =>
        {
            using Subject<int> source = new();
            var gates = Array.ConvertAll(ranks, static _ => new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously));
            TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
            List<int> results = [];
            using var subscription = source.SelectAsyncSequential(index => gates[index].Task)
                .Subscribe(results.Add, completed.SetException, completed.SetResult);
            var input = Enumerable.Range(0, ranks.Length).ToArray();
            foreach (var index in input)
            {
                source.OnNext(index);
            }

            source.OnCompleted();
            await Assert.That(completed.Task.IsCompleted).IsFalse();
            foreach (var index in input.OrderBy(index => ranks[index]))
            {
                gates[index].SetResult(index);
            }

            await completed.Task;
            await Assert.That(results.SequenceEqual(input)).IsTrue();
        });
}
