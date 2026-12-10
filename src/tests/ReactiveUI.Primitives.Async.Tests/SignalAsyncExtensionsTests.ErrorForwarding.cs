// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Checks that single-source operators pass a resumable error from their source straight through.</summary>
public sealed partial class SignalAsyncExtensionsTests
{
    /// <summary>Gets the single-source operators that forward a resumable error unchanged.</summary>
    /// <returns>One factory per operator; each builds over its first argument only.</returns>
    public static IEnumerable<Func<AsyncFuzzOperator>> ErrorForwardingOperators()
    {
        AsyncFuzzOperator[] operators =
        [
            new("skip while", static (a, _) => a.SkipWhile(static v => v < 0)),
            new("skip while async", static (a, _) => a.SkipWhile(static (_, _) => new(true))),
            new("take while", static (a, _) => a.TakeWhile(static v => v < FuzzFill)),
            new("take while async", static (a, _) => a.TakeWhile(static (_, _) => new(true))),
            new("distinct", static (a, _) => a.Distinct()),
            new("distinct by", static (a, _) => a.DistinctBy(static v => v)),
            new("distinct until changed", static (a, _) => a.DistinctUntilChanged()),
            new("distinct until changed by", static (a, _) => a.DistinctUntilChangedBy(static v => v)),
            new("where", static (a, _) => a.Where(static _ => true)),
            new("where async", static (a, _) => a.Where(static (_, _) => new(true))),
            new("skip", static (a, _) => a.Skip(1)),
            new("take", static (a, _) => a.Take(FuzzCount)),
            new("cast", static (a, _) => a.Select(static v => (object)v).Cast<object, int>()),
            new("of type", static (a, _) => a.Select(static v => (object)Text(v)).OfType<object, string>().Select(static s => s.Length)),
            new("select", static (a, _) => a.Select(static v => v + 1)),
            new("select async", static (a, _) => a.Select(static (v, _) => new ValueTask<int>(v + 1))),
            new("scan", static (a, _) => a.Scan(0, static (acc, v) => acc + v)),
            new("scan async", static (a, _) => a.Scan(0, static (acc, v, _) => new ValueTask<int>(acc + v))),
            new("where is not null", static (a, _) => a.Select(static v => (string?)Text(v)).WhereIsNotNull().Select(static s => s.Length)),
            new("skip while null", static (a, _) => a.Select(static v => (string?)Text(v)).SkipWhileNull().Select(static s => s!.Length)),
            new("pairwise", static (a, _) => a.Pairwise().Select(static pair => pair.Current)),
            new("latest or default", static (a, _) => a.LatestOrDefault(0)),
            new("wait until", static (a, _) => a.WaitUntil(static _ => false)),
            new("as signal", static (a, _) => a.AsSignal().Select(static _ => 0)),
            new("not", static (a, _) => a.Select(static v => v > 0).Not().Select(static t => t ? 1 : 0)),
            new("where true", static (a, _) => a.Select(static v => v > 0).WhereTrue().Select(static t => t ? 1 : 0)),
            new("where false", static (a, _) => a.Select(static v => v > 0).WhereFalse().Select(static t => t ? 1 : 0)),
        ];

        foreach (var entry in operators)
        {
            yield return () => entry;
        }
    }

    /// <summary>Verifies that the operator forwards a resumable error from its source to the observer, unchanged.</summary>
    /// <param name="entry">The operator under test.</param>
    /// <returns>A <see cref="Task"/> representing the asynchronous test operation.</returns>
    [Test]
    [MethodDataSource(nameof(ErrorForwardingOperators))]
    public async Task WhenTheSourceSendsAResumableError_ThenTheOperatorForwardsIt(AsyncFuzzOperator entry)
    {
        var signal = Signal.Create<int>();
        TaskCompletionSource<Exception> received = new(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var subscription = await entry.Build(signal.Values, signal.Values).SubscribeAsync(
            static (_, _) => default,
            (error, _) =>
            {
                IgnoredResult.Of(received.TrySetResult(error));
                return default;
            });
        InvalidOperationException expected = new("resumable");

        await signal.OnErrorResumeAsync(expected, CancellationToken.None);

        await Assert.That(await received.Task).IsSameReferenceAs(expected);
    }
}
