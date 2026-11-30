// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using CsCheck;

namespace ReactiveUI.Primitives.Extensions.Tests.Operators;

/// <summary>Checks sequential projection when the result tasks become ready in different orders.</summary>
public partial class SelectAsyncSequentialObservableTests
{
    /// <summary>The largest number of pending results.</summary>
    private const int InputLimit = 16;

    /// <summary>Bounds the wait if the queued projection fails to finish.</summary>
    private static readonly TimeSpan CompletionTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Source order determines output order, not the order in which projection tasks finish.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    public Task SequentialProjectionPreservesSourceOrder() =>
        Gen.Int.Array[1, InputLimit].SampleAsync(static async ranks =>
        {
            using System.Reactive.Subjects.Subject<int> source = new();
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

    /// <summary>Completion raised inside a source callback prevents that value from starting a projection.</summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [System.Runtime.CompilerServices.MethodImpl(System.Runtime.CompilerServices.MethodImplOptions.AggressiveInlining)]
    public Task ReentrantCompletionDoesNotProjectTheInFlightValue() =>
        Gen.Select(Gen.Int.Array[2, InputLimit], Gen.Int[0, InputLimit])
            .SampleAsync(static async (values, pivot) =>
            {
                using System.Reactive.Subjects.Subject<int> source = new();
                var stopAt = 1 + (pivot % (values.Length - 1));
                var index = 0;
                using var completeSource = source.Subscribe(_ =>
                {
                    if (index == stopAt)
                    {
                        source.OnCompleted();
                    }

                    index++;
                });

                List<int> started = [];
                List<int> delivered = [];
                TaskCompletionSource<int> pending = new(TaskCreationOptions.RunContinuationsAsynchronously);
                TaskCompletionSource completed = new(TaskCreationOptions.RunContinuationsAsynchronously);
                using var subscription = source.SelectAsyncSequential(value =>
                {
                    started.Add(value);
                    return started.Count == stopAt ? pending.Task : Task.FromResult(value);
                }).Subscribe(delivered.Add, completed.SetException, completed.SetResult);

                foreach (var value in values)
                {
                    source.OnNext(value);
                }

                await Assert.That(completed.Task.IsCompleted).IsFalse();
                pending.SetResult(values[stopAt - 1]);
                using CancellationTokenSource timeout = new(CompletionTimeout);
                await completed.Task.WaitAsync(timeout.Token);
                await Assert.That(started.SequenceEqual(values.Take(stopAt))).IsTrue();
                await Assert.That(delivered.SequenceEqual(started)).IsTrue();
            });
}
