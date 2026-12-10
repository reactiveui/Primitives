// Copyright (c) ReactiveUI and Contributors. All rights reserved.
// ReactiveUI and Contributors licenses this file to you under the MIT license.
// See the LICENSE file in the project root for full license information.

using System.Runtime.CompilerServices;
using CsCheck;
using ReactiveUI.Primitives.Async.Disposables;
using ReactiveUI.Primitives.Async.Signals;

namespace ReactiveUI.Primitives.Async.Tests;

/// <summary>Fuzz table entries for the async factories and operators the other tables do not list.</summary>
public sealed partial class SignalAsyncExtensionsTests
{
    /// <summary>The most values in a generated list for the terminal-method property.</summary>
    private const int FuzzListLength = 8;

    /// <summary>The largest magnitude of a generated value for the terminal-method property.</summary>
    private const int FuzzValueRange = 10;

    /// <summary>Behaviour-signal options for the concurrent, stateless publishing option.</summary>
    private static readonly BehaviorSignalCreationOptions ConcurrentStatelessBehaviorOptions =
        new() { PublishingOption = PublishingOption.Concurrent, IsStateless = true };

    /// <summary>Replay-latest options for the concurrent, stateless publishing option.</summary>
    private static readonly ReplayLatestSignalCreationOptions ConcurrentStatelessReplayLatestOptions =
        new() { PublishingOption = PublishingOption.Concurrent, IsStateless = true };

    /// <summary>
    /// For any list of values, every task-returning terminal method gives the same answer as LINQ over the same list,
    /// and an empty list makes the ones that need a value fail.
    /// </summary>
    /// <returns>A task representing the asynchronous test.</returns>
    [Test]
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task TerminalMethodsMatchLinqForAnyValues() =>
        Gen.Int[-FuzzValueRange, FuzzValueRange].Array[0, FuzzListLength].SampleAsync(static async values =>
        {
            var source = SignalAsync.FromEnumerable(values);
            List<int> seen = [];
            await source.ForEachAsync(seen.Add);
            List<int> seenAsync = [];
            await source.ForEachAsync((v, _) =>
            {
                seenAsync.Add(v);
                return default;
            });
            await source.WaitCompletionAsync();
            var matches = await source.AllAsync(static v => v > 0) == Array.TrueForAll(values, static v => v > 0)
                && await source.AnyAsync() == (values.Length > 0)
                && await source.AnyAsync(static v => v > FuzzProbe) == Array.Exists(values, static v => v > FuzzProbe)
                && await source.ContainsAsync(FuzzProbe) == values.Contains(FuzzProbe)
                && await source.LongCountAsync() == values.Length
                && await source.LongCountAsync(static v => v < 0) == values.Count(static v => v < 0)
                && await source.ReduceAsync(0, static (acc, v) => acc + v) == values.Sum()
                && await source.AggregateAsync(0, static (acc, v, _) => new ValueTask<int>(acc + v)) == values.Sum()
                && (await SignalAsync.FromEnumerable(values.Distinct()).ToDictionaryAsync(static v => v, null, CancellationToken.None)).Count == values.Distinct().Count()
                && seen.SequenceEqual(values)
                && seenAsync.SequenceEqual(values);
            if (values.Length > 0)
            {
                return matches && await source.LastAsync() == values[^1] && await source.FirstAsync() == values[0]
                    && await SingleMatchesAsync(source, values);
            }

            try
            {
                await source.LastAsync();
                return false;
            }
            catch (InvalidOperationException)
            {
                return matches;
            }
        });

    /// <summary>
    /// Lists the async factories and the remaining operators under fuzz. A factory ignores the two sources, so the
    /// generated scripts only decide where the disposal falls. Time-based entries use a provider that never advances,
    /// which exercises subscription and disposal without waiting on real time.
    /// </summary>
    /// <returns>The named operators.</returns>
    private static AsyncFuzzOperator[] SourceAsyncFuzzOperators() =>
    [
        new("range", static (_, _) => SignalAsync.Range(1, FuzzProbe)),
        new("sequence", static (_, _) => SignalAsync.Sequence(1, FuzzProbe)),
        new("from enumerable", static (_, _) => SignalAsync.FromEnumerable([1, FuzzCount, FuzzProbe])),
        new("from async", static (_, _) => SignalAsync.FromAsync(static _ => new ValueTask<int>(FuzzFill))),
        new("start", static (_, _) => SignalAsync.Start(static () => FuzzFill)),
        new("start on a task scheduler", static (_, _) => SignalAsync.Start(static () => FuzzFill, TaskScheduler.Default)),
        new("interval", static (_, _) => SignalAsync.Interval(FuzzLongDelay, new ManualTimeProvider()).Map(static v => (int)v)),
        new("background job", static (_, _) => SignalAsync.CreateAsBackgroundJob<int>(SendFillAndCompleteAsync, startSynchronously: true)),
        new("use", static (a, _) => SignalAsync.Use(static _ => new ValueTask<IAsyncDisposable>(DisposableAsync.Empty), _ => a)),
        new("using", static (a, _) => SignalAsync.Using(static _ => new ValueTask<IAsyncDisposable>(DisposableAsync.Empty), _ => a)),
        new("delay", static (a, _) => a.Delay(FuzzLongDelay, new ImmediateTimeProvider())),
        new("do on subscribe async", static (a, _) => a.DoOnSubscribe(static _ => default)),
        new("do async", static (a, _) => a.Do(static (_, _) => default)),
        new("take until token", static (a, _) => a.TakeUntil(CancellationToken.None)),
        new("take until cancelled token", static (a, _) => a.TakeUntil(new CancellationToken(true))),
        new("take until completed task", static (a, _) => a.TakeUntil(Task.CompletedTask)),
        new("take until pending task", static (a, _) => a.TakeUntil(new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task)),
        new("take until delegate", static (a, _) => a.TakeUntil(static _ => DisposableAsync.Empty)),
        new("keep with", static (a, _) => a.KeepWith(FuzzCount, static (s, v) => v % s == 0)),
        new("map with", static (a, _) => a.MapWith(FuzzCount, static (s, v) => v * s)),
        new("pairwise", static (a, _) => a.Pairwise().Map(static p => p.Previous + p.Current)),
        new("skip while null", static (a, _) => a.Map(static v => v % FuzzCount == 0 ? null : Text(v)).SkipWhileNull().Map(static s => s?.Length ?? 0)),
        new("where false", static (a, _) => a.Map(static v => v > 0).WhereFalse().Map(static b => b ? 1 : 0)),
        new("blend static", static (a, b) => SignalAsync.Blend(a, b)),
        new("task to async signal", static (_, _) => Task.FromResult(FuzzFill).ToAsyncSignal()),
        new("publish concurrent ref count", static (a, _) => ConnectableSignalAsync<int>.Publish(a, ConcurrentOptions(isStateless: false)).RefCount()),
        new("publish concurrent stateless ref count", static (a, _) => ConnectableSignalAsync<int>.Publish(a, ConcurrentOptions(isStateless: true)).RefCount()),
        new("publish concurrent stateless with initial ref count", static (a, _) => ConnectableSignalAsync<int>.Publish(a, FuzzFill, ConcurrentStatelessBehaviorOptions).RefCount()),
        new("replay latest concurrent stateless ref count", static (a, _) => ConnectableSignalAsync<int>.ReplayLatestPublish(a, ConcurrentStatelessReplayLatestOptions).RefCount()),
        new("publish default options ref count", static (a, _) => ConnectableSignalAsync<int>.Publish(a, SignalCreationOptions.Default).RefCount()),
        new("publish default behavior options ref count", static (a, _) => ConnectableSignalAsync<int>.Publish(a, FuzzFill, BehaviorSignalCreationOptions.Default).RefCount()),
        new("replay latest default options ref count", static (a, _) => ConnectableSignalAsync<int>.ReplayLatestPublish(a, ReplayLatestSignalCreationOptions.Default).RefCount()),
        new("chain", static (a, b) => SignalAsync.Chain(a, b)),
        new("defer", static (a, _) => SignalAsync.Defer(() => a)),
        new("defer async", static (a, _) => SignalAsync.Defer(_ => new ValueTask<IObservableAsync<int>>(a))),
        new("bind", static (a, b) => a.Bind(_ => b)),
        new("keep not null rx", static (a, _) => a.Map(static v => v % FuzzCount == 0 ? null : Text(v)).KeepNotNull().Map(static s => s.Length)),
        new("combine latest list rx", static (a, b) => new[] { a, b }.CombineLatest().Map(static list => list.Sum())),
        new("combine latest selector rx", static (a, b) => new[] { a, b }.CombineLatest(static list => list.Sum())),
        new("select many rx", static (a, b) => a.SelectMany(_ => b)),
        new("select many async rx", static (a, b) => a.SelectMany((_, _) => new ValueTask<IObservableAsync<int>>(b))),
        new("select many result rx", static (a, b) => a.SelectMany(_ => b, static (x, y) => x + y)),
        new("pair", static (a, b) => a.Pair(b, static (x, y) => x + y)),
        new("mapped signal", static (a, _) => SignalAsync.Create<int>((observer, cancellationToken) => SubscribeThroughMappedSignalAsync(a, observer, cancellationToken))),
    ];

    /// <summary>Feeds a source into a fresh signal whose values are mapped, and subscribes an observer to the mapped values.</summary>
    /// <param name="source">The source sent into the signal.</param>
    /// <param name="observer">The observer of the mapped values.</param>
    /// <param name="cancellationToken">Cancels the subscription.</param>
    /// <returns>A handle that ends both subscriptions.</returns>
    private static async ValueTask<IAsyncDisposable> SubscribeThroughMappedSignalAsync(
        IObservableAsync<int> source,
        IObserverAsync<int> observer,
        CancellationToken cancellationToken)
    {
        var mapped = Signal.Create<int>().MapValues(static values => values.Map(static v => v + 1));
        var output = await mapped.SubscribeAsync(observer, cancellationToken);
        var input = await source.SubscribeAsync(mapped, cancellationToken);
        return DisposableAsync.Create((input, output), static async pair =>
        {
            await pair.input.DisposeAsync();
            await pair.output.DisposeAsync();
        });
    }

    /// <summary>Checks every single-or-default form against LINQ over the same values.</summary>
    /// <param name="source">The source of the values.</param>
    /// <param name="values">The values, at least one.</param>
    /// <returns>Whether every form agreed with LINQ.</returns>
    private static async ValueTask<bool> SingleMatchesAsync(IObservableAsync<int> source, int[] values)
    {
        var single = values.Length == 1 ? values[0] : FuzzFill;
        var matching = values.Where(static v => v > FuzzProbe).ToArray();
        var singleMatching = matching.Length == 1 ? matching[0] : FuzzFill;
        return await OrFillAsync(source.SingleOrDefaultAsync()) == single
            && await OrFillAsync(source.SingleOrDefaultAsync(CancellationToken.None)) == single
            && await OrFillAsync(source.SingleOrDefaultAsync(FuzzFill)) == single
            && await OrFillAsync(source.SingleOrDefaultAsync(FuzzFill, CancellationToken.None)) == single
            && await OrFillAsync(source.SingleOrDefaultAsync(static v => v > FuzzProbe, FuzzFill)) == singleMatching
            && await OrFillAsync(source.SingleOrDefaultAsync(static v => v > FuzzProbe, FuzzFill, CancellationToken.None)) == singleMatching;
    }

    /// <summary>Awaits a single-or-default call, mapping the failure for more than one value to the fill value.</summary>
    /// <param name="pending">The pending call.</param>
    /// <returns>The value, or the fill value when the source held more than one candidate.</returns>
    private static async ValueTask<int> OrFillAsync(ValueTask<int> pending)
    {
        try
        {
            return await pending;
        }
        catch (InvalidOperationException)
        {
            return FuzzFill;
        }
    }

    /// <summary>Builds signal options for the concurrent publishing option.</summary>
    /// <param name="isStateless">Whether the signal keeps no state between subscribers.</param>
    /// <returns>The options.</returns>
    private static SignalCreationOptions ConcurrentOptions(bool isStateless) =>
        new() { PublishingOption = PublishingOption.Concurrent, IsStateless = isStateless };

    /// <summary>A background job that sends one value and completes.</summary>
    /// <param name="observer">The observer the job sends to.</param>
    /// <param name="cancellationToken">Cancelled when the subscription is disposed.</param>
    /// <returns>A task that completes once the job has finished.</returns>
    private static async ValueTask SendFillAndCompleteAsync(IObserverAsync<int> observer, CancellationToken cancellationToken)
    {
        await observer.OnNextAsync(FuzzFill, cancellationToken);
        await observer.OnCompletedAsync(Result.Success);
    }
}
